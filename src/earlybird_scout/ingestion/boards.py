from datetime import timedelta
from typing import Dict, List, Optional, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from earlybird_scout.common.company import normalize_company
from earlybird_scout.common.db import is_sqlite, url_hash, utcnow
from earlybird_scout.common.logging import get_logger
from earlybird_scout.ingestion import config
from earlybird_scout.ingestion.utils import AtsJobRef

logger = get_logger(name="earlybird_scout-ingestion")


def upsert_ats_companies(
    session: Session,
    refs: List[AtsJobRef],
    discovered_via: str = "manual",
    company_names: Optional[Dict[Tuple[str, str], Optional[str]]] = None,
) -> int:
    """Upsert ATS boards into ats_company and pull forward boards with unseen job sightings."""
    company_names = company_names or {}
    deduped = {(ref.provider, ref.board_token) for ref in refs if ref.board_token}
    if not deduped:
        return 0

    sql = text(
        """
        INSERT INTO ats_company (provider, board_token, company_name, discovered_via)
        VALUES (:provider, :board_token, :company_name, :discovered_via)
        ON CONFLICT (provider, board_token) DO UPDATE SET
            company_name = COALESCE(ats_company.company_name, EXCLUDED.company_name)
        """
    )

    try:
        for provider, board_token in sorted(deduped):
            session.execute(
                sql,
                {
                    "provider": provider,
                    "board_token": board_token,
                    "company_name": normalize_company(
                        company_names.get((provider, board_token))
                    ),
                    "discovered_via": discovered_via,
                },
            )
        sightings = sorted(
            {
                (ref.provider, ref.board_token, ref.job_id)
                for ref in refs
                if ref.board_token and ref.job_id is not None
            }
        )
        pulled_forward = 0
        if sightings:
            if is_sqlite(session):
                now = utcnow()
                cutoff = now - timedelta(seconds=config.SIGHTING_MIN_GAP)
                for provider, board_token, job_id in sightings:
                    pulled_forward += session.execute(
                        text(
                            """
                            UPDATE ats_company SET next_poll_at = :now
                            WHERE provider = :provider AND board_token = :board_token
                                AND active = 1 AND next_poll_at > :now
                                AND (last_polled_at IS NULL OR last_polled_at < :cutoff)
                                AND NOT EXISTS (
                                    SELECT 1 FROM job_posting jp
                                    WHERE jp.ats_provider = :provider
                                        AND jp.ats_job_id = :job_id
                                        AND ats_company.last_success_at > jp.created_at
                                )
                            """
                        ),
                        {
                            "now": now,
                            "cutoff": cutoff,
                            "provider": provider,
                            "board_token": board_token,
                            "job_id": job_id,
                        },
                    ).rowcount
            else:
                providers, tokens, job_ids = map(list, zip(*sightings))
                pulled_forward = session.execute(
                    text(
                        """
                    UPDATE ats_company c SET next_poll_at = now()
                    WHERE c.active AND c.next_poll_at > now()
                        AND (c.last_polled_at IS NULL OR
                             c.last_polled_at < now() - :min_gap * interval '1 second')
                        AND EXISTS (
                            SELECT 1 FROM unnest(
                                CAST(:providers AS text[]), CAST(:tokens AS text[]),
                                CAST(:job_ids AS text[])
                            ) AS r(provider, board_token, job_id)
                            WHERE r.provider = c.provider AND r.board_token = c.board_token
                                AND NOT EXISTS (
                                    SELECT 1 FROM job_posting jp
                                    WHERE jp.ats_provider = r.provider
                                        AND jp.ats_job_id = r.job_id
                                        AND c.last_success_at > jp.created_at
                                )
                        )
                """
                    ),
                    {
                        "providers": providers,
                        "tokens": tokens,
                        "job_ids": job_ids,
                        "min_gap": config.SIGHTING_MIN_GAP,
                    },
                ).rowcount
        session.commit()
    except Exception:
        session.rollback()
        raise
    logger.info("Pulled forward %s ATS boards from new job sightings", pulled_forward)
    return len(deduped)


def invalid_posting_reason(values: dict) -> Optional[str]:
    import math
    from datetime import date
    from numbers import Real

    for name in ("title", "application_url"):
        v = values.get(name)
        if not isinstance(v, str) or not v.strip():
            return f"{name} is required"
    for name, value in values.items():
        if value is None:
            continue
        if name in ("salary_low", "salary_high"):
            if (
                isinstance(value, bool)
                or not isinstance(value, Real)
                or not math.isfinite(value)
                or not -2147483648 <= value <= 2147483647
            ):
                return f"{name} must fit a finite Postgres integer"
        elif name == "is_remote":
            if not isinstance(value, bool):
                return "is_remote must be boolean"
        elif name == "date_posted":
            if not isinstance(value, date) or not isinstance(value.year, int):
                return "date_posted must be a date"
        elif not isinstance(value, str) or "\x00" in value:
            return f"{name} must be text without NUL"
    return None


def upsert_job_postings(session: Session, job_postings: list, source: str) -> int:
    """Bulk upsert job postings with INSERT ON CONFLICT DO NOTHING."""
    if not job_postings:
        return 0

    sqlite = is_sqlite(session)
    if sqlite:
        sql = text(
            """
            INSERT INTO job_posting (
                title, normalized_title, company_name, company_industry, location, is_remote,
                salary_low, salary_high, application_provider, application_url,
                application_url_hash, description, date_posted, job_level, source,
                ats_provider, ats_board_token, ats_job_id
            )
            VALUES (
                :title, :normalized_title, :company_name, :company_industry, :location, :is_remote,
                :salary_low, :salary_high, :application_provider, :application_url,
                :application_url_hash, :description, :date_posted, :job_level, :source,
                :ats_provider, :ats_board_token, :ats_job_id
            )
            ON CONFLICT DO NOTHING
            """
        )
    else:
        sql = text(
            """
            INSERT INTO job_posting (
                title, normalized_title, company_name, company_industry, location, is_remote,
                salary_low, salary_high, application_provider, application_url,
                description, date_posted, job_level, source,
                ats_provider, ats_board_token, ats_job_id
            )
            VALUES (
                :title, :normalized_title, :company_name, :company_industry, :location, :is_remote,
                :salary_low, :salary_high, :application_provider, :application_url,
                :description, :date_posted, :job_level, :source,
                :ats_provider, :ats_board_token, :ats_job_id
            )
            ON CONFLICT DO NOTHING
            RETURNING id
            """
        )

    inserted = skipped = invalid = 0
    try:
        for posting in job_postings:
            values = {
                name: getattr(posting, name, None)
                for name in (
                    "title",
                    "normalized_title",
                    "company_name",
                    "company_industry",
                    "location",
                    "is_remote",
                    "salary_low",
                    "salary_high",
                    "application_provider",
                    "application_url",
                    "description",
                    "date_posted",
                    "job_level",
                    "ats_provider",
                    "ats_board_token",
                    "ats_job_id",
                )
            }
            values["source"] = source
            values["company_name"] = normalize_company(values["company_name"])
            reason = invalid_posting_reason(values)
            if reason:
                invalid += 1
                logger.warning(
                    "Dropping invalid posting (%s): %s",
                    reason,
                    values.get("application_url"),
                )
                continue
            if sqlite:
                values["application_url_hash"] = url_hash(values["application_url"])
            result = session.execute(sql, values)
            if result.rowcount and result.rowcount > 0:
                inserted += 1
            else:
                skipped += 1
        session.commit()
    except Exception:
        session.rollback()
        raise
    logger.info(
        "Inserted %s postings; %s conflicts; %s invalid", inserted, skipped, invalid
    )
    return inserted
