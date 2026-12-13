"""Storage adapter boundary between the matcher engine and host database tables."""

from datetime import timedelta
import json
from typing import Any, List, Optional, Protocol

from sqlalchemy import text

from earlybird_scout.common.company import company_key, company_key_sql
from earlybird_scout.common.db import is_sqlite, parse_list, url_hash, utcnow
from earlybird_scout.matcher.config import DEDUP_WINDOW_DAYS
from earlybird_scout.matcher.helpers import eligible_matches, lock_owners
from earlybird_scout.matcher.types import MatchResult


class MatcherAdapter(Protocol):
    search_table: str
    search_fk_col: str
    ai_usage_owner_col: str

    def load_searches(self, conn: Any, search_id: Optional[int] = None) -> List[dict]: ...

    def write_matches(self, conn: Any, matches: List[MatchResult]) -> int: ...

    def refresh_match_scores(
        self, conn: Any, search: dict, rows: List[dict]
    ) -> None: ...

    def on_missing_resume(self, conn: Any, search: dict) -> None: ...

    def on_matches_written(self, search_id: Optional[int] = None) -> None: ...


class EarlybirdScoutAdapter:
    """Default storage adapter targeting Earlybird Scout's search_profile and job_match tables."""

    search_table = "search_profile"
    search_fk_col = "search_profile_id"
    ai_usage_owner_col = "search_profile_id"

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

    def refresh_match_scores(
        self, conn: Any, search: dict, rows: List[dict]
    ) -> None:
        if not rows:
            return
        payload = [
            {
                "id": r["job"]["id"],
                "score": r["score"],
                "detail": r["detail"],
            }
            for r in rows
            if r.get("score") is not None
        ]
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
                """
            ),
            {"rows": json.dumps(payload), "pid": search["id"]},
        )

    def on_missing_resume(self, conn: Any, search: dict) -> None:
        return None

    def on_matches_written(self, search_id: Optional[int] = None) -> None:
        return None
