"""Storage adapter boundary between the matcher engine and host database tables."""

from datetime import timedelta
import json
from typing import Any, List, Optional, Protocol

from sqlalchemy import bindparam, text

from earlybird_scout.common.company import company_key, company_key_sql
from earlybird_scout.common.db import is_sqlite, parse_list, url_hash, utcnow
from earlybird_scout.matcher.config import DEDUP_WINDOW_DAYS
from earlybird_scout.matcher.helpers import eligible_matches, lock_owners
from earlybird_scout.matcher.types import MatchResult


class MatcherAdapter(Protocol):
    search_table: str
    search_fk_col: str
    owner_key: str

    def load_searches(self, conn: Any, search_id: Optional[int] = None) -> List[dict]: ...

    def find_pending_backfill_ids(self, conn: Any) -> List[int]: ...

    def snapshot_current(self, conn: Any, search: dict, query_hash: str) -> bool: ...

    def mark_needs_backfill(
        self, conn: Any, search_id: int, return_updated_at: bool = False
    ) -> Any: ...

    def clear_needs_backfill(
        self, conn: Any, search_id: int, search_revision: int
    ) -> None: ...

    def is_needs_backfill(self, conn: Any, search_id: int) -> bool: ...

    def write_matches(self, conn: Any, matches: List[MatchResult]) -> int: ...

    def reconcile_scores(
        self, conn: Any, search: dict, rows: List[dict]
    ) -> None: ...

    def on_missing_resume(self, conn: Any, search: dict) -> None: ...

    def on_before_ongoing_run(self, engine: Any) -> None: ...

    def on_matches_written(self, search_id: Optional[int] = None) -> None: ...

    def should_promote(self, search: dict) -> bool: ...

    def mark_jobs_matched(self, conn: Any, job_ids: List[int]) -> None: ...

    def log_ai_usage(
        self,
        conn: Any,
        *,
        purpose: str,
        provider: str,
        model: Optional[str],
        input_tokens: Optional[int],
        output_tokens: Optional[int],
        cost_usd: float,
        context: Optional[dict],
        metadata_json: str,
    ) -> Optional[int]: ...

    def query_ai_spend_24h(self, conn: Any) -> tuple[float, dict[int, float]]: ...


class EarlybirdScoutAdapter:
    """Default storage adapter targeting Earlybird Scout's search_profile and job_match tables."""

    search_table = "search_profile"
    search_fk_col = "search_profile_id"
    owner_key = "owner_id"

    def load_searches(self, conn: Any, search_id: Optional[int] = None) -> List[dict]:
        rows = conn.execute(
            text(
                """
                SELECT sp.id,
                       sp.id AS owner_id,
                       sp.name,
                       sp.job_title,
                       nullif(trim(sp.resume_text), '') AS resume_text,
                       (nullif(trim(sp.resume_text), '') IS NOT NULL) AS has_resume_upload,
                       sp.exclude,
                       sp.level,
                       sp.remote_ok,
                       sp.metros,
                       sp.related_titles,
                       sp.needs_backfill,
                       sp.search_revision,
                       sp.last_search_timestamp,
                       sp.updated_at
                FROM search_profile sp
                WHERE sp.active = true
                  AND (:id IS NULL OR sp.id = :id)
                ORDER BY (
                    SELECT mr.created_at FROM match_run mr
                    WHERE mr.search_profile_id = sp.id
                    ORDER BY mr.id DESC LIMIT 1
                ) ASC NULLS FIRST, sp.id
                """
            ),
            {"id": search_id},
        ).mappings()
        out = []
        for r in rows:
            d = dict(r)
            d["metros"] = parse_list(d.get("metros"))
            d["related_titles"] = parse_list(d.get("related_titles")) or []
            d["remote_ok"] = bool(d.get("remote_ok", True))
            d["needs_backfill"] = bool(d.get("needs_backfill", False))
            d["has_resume_upload"] = bool(d.get("has_resume_upload", False))
            out.append(d)
        return out

    def find_pending_backfill_ids(self, conn: Any) -> List[int]:
        if is_sqlite(conn):
            cutoff = utcnow() - timedelta(minutes=15)
            rows = conn.execute(
                text(
                    """
                    SELECT sp.id
                    FROM search_profile sp
                    WHERE sp.needs_backfill = 1 AND sp.active = 1
                      AND NOT EXISTS (
                          SELECT 1 FROM match_run mr
                          WHERE mr.id = (
                              SELECT latest.id FROM match_run latest
                              WHERE latest.search_profile_id = sp.id
                              ORDER BY latest.id DESC LIMIT 1
                          )
                            AND mr.error IS NOT NULL
                            AND mr.created_at > :cutoff
                            AND coalesce(sp.updated_at, sp.created_at) <= mr.created_at
                      )
                    ORDER BY (
                        SELECT mr.created_at FROM match_run mr
                        WHERE mr.search_profile_id = sp.id
                        ORDER BY mr.id DESC LIMIT 1
                    ) ASC NULLS FIRST, sp.id
                    """
                ),
                {"cutoff": cutoff},
            ).scalars()
            return list(rows)
        rows = conn.execute(
            text(
                """
                SELECT id FROM search_profile
                WHERE needs_backfill AND active
                  AND NOT EXISTS (
                      SELECT 1 FROM match_run mr
                      WHERE mr.id = (
                          SELECT latest.id FROM match_run latest
                          WHERE latest.search_profile_id = search_profile.id
                          ORDER BY latest.id DESC LIMIT 1
                      )
                        AND mr.error IS NOT NULL
                        AND mr.created_at > now() - interval '15 minutes'
                        AND coalesce(search_profile.updated_at, search_profile.created_at) <= mr.created_at
                  )
                ORDER BY (
                    SELECT mr.created_at FROM match_run mr
                    WHERE mr.search_profile_id = search_profile.id
                    ORDER BY mr.id DESC LIMIT 1
                ) ASC NULLS FIRST, id
                """
            )
        ).scalars()
        return list(rows)

    def snapshot_current(self, conn: Any, search: dict, query_hash: str) -> bool:
        from earlybird_scout.matcher.v2 import has_resume, search_query
        from earlybird_scout.matcher.v2_clients import digest

        lock_clause = "" if is_sqlite(conn) else " FOR UPDATE"
        conn.execute(
            text(f"SELECT id FROM search_profile WHERE id = :id{lock_clause}"),
            {"id": search["id"]},
        )
        current = self.load_searches(conn, search["id"])
        if not current:
            return False
        fields = (
            "job_title",
            "related_titles",
            "remote_ok",
            "metros",
            "exclude",
            "level",
        )
        return (
            has_resume(current[0])
            and all(current[0].get(key) == search.get(key) for key in fields)
            and digest(search_query(current[0])) == query_hash
        )

    def mark_needs_backfill(
        self, conn: Any, search_id: int, return_updated_at: bool = False
    ) -> Any:
        if return_updated_at:
            return conn.execute(
                text(
                    "UPDATE search_profile SET needs_backfill = true, updated_at = CURRENT_TIMESTAMP "
                    "WHERE id = :id RETURNING updated_at"
                ),
                {"id": search_id},
            ).scalar()
        if is_sqlite(conn):
            conn.execute(
                text(
                    "UPDATE search_profile SET needs_backfill = 1 "
                    "WHERE id = :id AND (needs_backfill IS NULL OR needs_backfill != 1)"
                ),
                {"id": search_id},
            )
        else:
            conn.execute(
                text(
                    "UPDATE search_profile SET needs_backfill = true "
                    "WHERE id = :id AND needs_backfill IS DISTINCT FROM true"
                ),
                {"id": search_id},
            )
        return None

    def clear_needs_backfill(
        self, conn: Any, search_id: int, search_revision: int
    ) -> None:
        conn.execute(
            text(
                "UPDATE search_profile SET needs_backfill = false, updated_at = CURRENT_TIMESTAMP "
                "WHERE id = :id AND search_revision = :rev"
            ),
            {"id": search_id, "rev": search_revision},
        )

    def is_needs_backfill(self, conn: Any, search_id: int) -> bool:
        return bool(
            conn.execute(
                text("SELECT needs_backfill FROM search_profile WHERE id = :id"),
                {"id": search_id},
            ).scalar()
        )

    def write_matches(self, conn: Any, matches: List[MatchResult]) -> int:
        unique = eligible_matches(matches)
        if not unique:
            return 0

        lock_owners(conn, [m.owner_id for m in unique])

        if is_sqlite(conn):
            cutoff = utcnow() - timedelta(days=DEDUP_WINDOW_DAYS)
            written = 0
            for m in unique:
                pid = m.search_id or m.owner_id
                existing_rows = conn.execute(
                    text(
                        """
                        SELECT jp.id, jp.company_name, jp.application_provider,
                               jp.ats_board_token, jp.application_url, jp.title
                        FROM job_match jm
                        JOIN job_posting jp ON jp.id = jm.job_posting_id
                        WHERE jm.search_profile_id = :pid
                          AND jm.created_at >= :cutoff
                        """
                    ),
                    {"pid": pid, "cutoff": cutoff},
                ).mappings()
                new_ck = company_key(
                    m.company_name,
                    m.application_provider,
                    m.ats_board_token,
                    m.application_url,
                    m.job_id,
                )
                new_title = (m.title or "").strip().lower()
                if any(
                    company_key(
                        r["company_name"],
                        r["application_provider"],
                        r["ats_board_token"],
                        r["application_url"],
                        r["id"],
                    )
                    == new_ck
                    and (r["title"] or "").strip().lower() == new_title
                    for r in existing_rows
                ):
                    continue
                res = conn.execute(
                    text(
                        """
                        INSERT INTO job_match (
                            job_posting_id, search_profile_id, application_url,
                            application_url_hash, application_provider,
                            match_score, match_source, match_detail
                        )
                        VALUES (
                            :job_posting_id, :search_profile_id, :application_url,
                            :application_url_hash, :application_provider,
                            :match_score, :match_source, :match_detail
                        )
                        ON CONFLICT (application_url_hash, search_profile_id) DO UPDATE SET
                            match_score = EXCLUDED.match_score,
                            match_source = EXCLUDED.match_source,
                            match_detail = EXCLUDED.match_detail,
                            updated_at = CURRENT_TIMESTAMP
                        """
                    ),
                    {
                        "job_posting_id": m.job_id,
                        "search_profile_id": pid,
                        "application_url": m.application_url,
                        "application_url_hash": url_hash(m.application_url),
                        "application_provider": m.application_provider or "unknown",
                        "match_score": m.match_score,
                        "match_source": json.dumps(m.match_source) if m.match_source is not None else None,
                        "match_detail": json.dumps(m.match_detail) if m.match_detail is not None else None,
                    },
                )
                written += res.rowcount or 0
            return written

        v2_rows = [
            {
                "id": m.job_id,
                "pid": m.search_id or m.owner_id,
                "score": m.match_score,
                "sources": m.match_source,
                "detail": m.match_detail,
            }
            for m in unique
        ]
        insert_query = text(
            f"""
            INSERT INTO job_match (
                job_posting_id, search_profile_id, application_url,
                application_provider, match_score, match_source, match_detail
            )
            SELECT m.job_posting_id, m.search_profile_id, m.application_url,
                   m.application_provider, v.score,
                   ARRAY(SELECT jsonb_array_elements_text(v.sources)), v.detail
            FROM unnest(
                CAST(:job_posting_ids AS int[]),
                CAST(:profile_ids AS int[]),
                CAST(:application_urls AS text[]),
                CAST(:application_providers AS text[])
            ) AS m(job_posting_id, search_profile_id, application_url, application_provider)
            JOIN jsonb_to_recordset(CAST(:v2 AS jsonb))
              AS v(id int, pid int, score real, sources jsonb, detail jsonb)
              ON v.id = m.job_posting_id AND v.pid = m.search_profile_id
            JOIN job_posting jp_new ON jp_new.id = m.job_posting_id
            WHERE NOT EXISTS (
                SELECT 1
                FROM job_match existing
                JOIN job_posting jp_old ON jp_old.id = existing.job_posting_id
                WHERE existing.search_profile_id = m.search_profile_id
                  AND existing.created_at >= now() - make_interval(days => :dedup_days)
                  AND {company_key_sql("jp_old")} = {company_key_sql("jp_new")}
                  AND lower(trim(coalesce(jp_old.title, ''))) = lower(trim(coalesce(jp_new.title, '')))
            )
            ON CONFLICT (application_url_hash, search_profile_id) DO UPDATE SET
                match_score = EXCLUDED.match_score,
                match_source = EXCLUDED.match_source,
                match_detail = EXCLUDED.match_detail,
                updated_at = now()
            """
        )
        result = conn.execute(
            insert_query,
            {
                "job_posting_ids": [m.job_id for m in unique],
                "profile_ids": [m.search_id or m.owner_id for m in unique],
                "application_urls": [m.application_url for m in unique],
                "application_providers": [m.application_provider for m in unique],
                "v2": json.dumps(v2_rows),
                "dedup_days": DEDUP_WINDOW_DAYS,
            },
        )
        return result.rowcount or 0

    def reconcile_scores(
        self, conn: Any, search: dict, rows: List[dict]
    ) -> None:
        payload = [
            {
                "id": r["job"]["id"],
                "score": r["score"],
                "detail": r["detail"],
            }
            for r in rows
            if r.get("score") is not None
        ]
        keep_ids = [item["id"] for item in payload]
        if search.get("needs_backfill"):
            if is_sqlite(conn):
                if keep_ids:
                    conn.execute(
                        text(
                            """
                            UPDATE job_match
                            SET match_score = NULL, updated_at = CURRENT_TIMESTAMP
                            WHERE search_profile_id = :pid
                              AND user_action IS NULL
                              AND match_score IS NOT NULL
                              AND job_posting_id NOT IN :ids
                            """
                        ).bindparams(bindparam("ids", expanding=True)),
                        {"pid": search["id"], "ids": keep_ids},
                    )
                else:
                    conn.execute(
                        text(
                            """
                            UPDATE job_match
                            SET match_score = NULL, updated_at = CURRENT_TIMESTAMP
                            WHERE search_profile_id = :pid
                              AND user_action IS NULL
                              AND match_score IS NOT NULL
                            """
                        ),
                        {"pid": search["id"]},
                    )
            else:
                conn.execute(
                    text(
                        """
                        UPDATE job_match
                        SET match_score = NULL, updated_at = now()
                        WHERE search_profile_id = :pid
                          AND user_action IS NULL
                          AND match_score IS NOT NULL
                          AND NOT (job_posting_id = ANY(CAST(:ids AS int[])))
                        """
                    ),
                    {"pid": search["id"], "ids": keep_ids},
                )
        if not payload:
            return
        if is_sqlite(conn):
            for item in payload:
                conn.execute(
                    text(
                        """
                        UPDATE job_match
                        SET match_score = :score,
                            match_detail = :detail,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE job_posting_id = :id
                          AND search_profile_id = :pid
                          AND user_action IS NULL
                        """
                    ),
                    {
                        "id": item["id"],
                        "score": item["score"],
                        "detail": json.dumps(item["detail"]) if item["detail"] is not None else None,
                        "pid": search["id"],
                    },
                )
            return
        conn.execute(
            text(
                """
                UPDATE job_match jm
                SET match_score = v.score,
                    match_detail = v.detail,
                    updated_at = now()
                FROM jsonb_to_recordset(CAST(:rows AS jsonb))
                  AS v(id int, score real, detail jsonb)
                WHERE jm.job_posting_id = v.id
                  AND jm.search_profile_id = :pid
                  AND jm.user_action IS NULL
                  AND (jm.match_score IS DISTINCT FROM v.score OR jm.match_detail IS DISTINCT FROM v.detail)
                """
            ),
            {"rows": json.dumps(payload), "pid": search["id"]},
        )

    def refresh_match_scores(
        self, conn: Any, search: dict, rows: List[dict]
    ) -> None:
        self.reconcile_scores(conn, search, rows)

    def on_missing_resume(self, conn: Any, search: dict) -> None:
        return None

    def on_before_ongoing_run(self, engine: Any) -> None:
        return None

    def on_matches_written(self, search_id: Optional[int] = None) -> None:
        return None

    def should_promote(self, search: dict) -> bool:
        return False

    def mark_jobs_matched(self, conn: Any, job_ids: List[int]) -> None:
        from earlybird_scout.matcher.helpers import mark_jobs_matched

        mark_jobs_matched(job_ids, conn)

    def log_ai_usage(
        self,
        conn: Any,
        *,
        purpose: str,
        provider: str,
        model: Optional[str],
        input_tokens: Optional[int],
        output_tokens: Optional[int],
        cost_usd: float,
        context: Optional[dict],
        metadata_json: str,
    ) -> Optional[int]:
        meta_expr = ":metadata" if is_sqlite(conn) else "CAST(:metadata AS jsonb)"
        result = conn.execute(
            text(
                f"""INSERT INTO ai_usage(service,purpose,provider,model,input_tokens,output_tokens,cost_usd,search_profile_id,metadata)
                VALUES ('matcher',:purpose,:provider,:model,:i,:o,:cost,:sid,{meta_expr}) RETURNING id"""
            ),
            {
                "purpose": purpose,
                "provider": provider,
                "model": model,
                "i": input_tokens,
                "o": output_tokens,
                "cost": cost_usd,
                "sid": (context or {}).get("id"),
                "metadata": metadata_json,
            },
        )
        return result.scalar()

    def query_ai_spend_24h(self, conn: Any) -> tuple[float, dict[int, float]]:
        if is_sqlite(conn):
            cutoff = utcnow() - timedelta(hours=24)
            spent = conn.execute(
                text(
                    "SELECT coalesce(sum(cost_usd), 0) FROM ai_usage "
                    "WHERE service = 'matcher' AND created_at > :cutoff"
                ),
                {"cutoff": cutoff},
            ).scalar()
            owners = conn.execute(
                text(
                    "SELECT search_profile_id, sum(cost_usd) FROM ai_usage "
                    "WHERE service = 'matcher' AND created_at > :cutoff "
                    "AND search_profile_id IS NOT NULL GROUP BY 1"
                ),
                {"cutoff": cutoff},
            ).all()
        else:
            spent = conn.execute(
                text(
                    "SELECT coalesce(sum(cost_usd), 0) FROM ai_usage "
                    "WHERE service = 'matcher' AND created_at > now() - interval '24 hours'"
                )
            ).scalar()
            owners = conn.execute(
                text(
                    "SELECT search_profile_id, sum(cost_usd) FROM ai_usage "
                    "WHERE service = 'matcher' AND created_at > now() - interval '24 hours' "
                    "AND search_profile_id IS NOT NULL GROUP BY 1"
                )
            ).all()
        return float(spent or 0.0), {int(k): float(v) for k, v in owners}
