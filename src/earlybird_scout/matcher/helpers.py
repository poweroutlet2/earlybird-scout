from typing import Any, List, Optional

from sqlalchemy import bindparam, text

from earlybird_scout.common.company import company_key
from earlybird_scout.common.config import get_engine
from earlybird_scout.common.db import is_sqlite, parse_list
from earlybird_scout.matcher.filters import split_csv
from earlybird_scout.matcher.match_strength import match_tier
from earlybird_scout.matcher.types import MatchResult, SearchMatchData

# Serializes match writes for one owner across the runner and adapters.
OWNER_LOCK_NAMESPACE = 81723

# Backfill workers and the ongoing pass share this pool.
engine = get_engine(pool_size=10, max_overflow=20)
_adapter = None


def get_adapter():
    global _adapter
    if _adapter is None:
        from earlybird_scout.matcher.adapters import EarlybirdScoutAdapter

        _adapter = EarlybirdScoutAdapter()
    return _adapter


def configure(engine: Any = None, adapter: Any = None) -> None:
    """Point the matcher at another database engine and/or storage adapter."""
    global _adapter
    if engine is not None:
        globals()["engine"] = engine
    if adapter is not None:
        _adapter = adapter


def search_to_match_data(search: dict) -> SearchMatchData:
    return {
        "search_id": search["id"],
        "owner_id": search["owner_id"],
        "job_title": search["job_title"],
        "exclude": split_csv(search.get("exclude")),
        "level": split_csv(search.get("level")),
        "remote_ok": bool(search.get("remote_ok", True)),
        "metros": parse_list(search.get("metros")),
    }


def match_company_key(match: MatchResult) -> str:
    return company_key(
        match.company_name,
        match.application_provider,
        match.ats_board_token,
        match.application_url,
        match.job_id,
    )


def match_title_key(match: MatchResult) -> str:
    return (match.title or "").strip().lower()


def eligible_matches(matches: List[MatchResult]) -> List[MatchResult]:
    """Keep scored tier 1-2 matches, one per owner+company+title and owner+URL.

    Adapters still need a set-based check against rows already stored, since
    this only sees the current batch.
    """
    scored = [
        m
        for m in matches
        if m.match_score is not None
        and 0 <= m.match_score <= 1
        and match_tier(
            (m.match_detail or {}).get("probabilities"),
            m.match_score,
            m.title,
            m.search_levels,
            m.search_title,
        )
        <= 2
    ]
    seen = set()
    unique: List[MatchResult] = []
    for match in sorted(scored, key=lambda m: m.search_id or float("inf")):
        key = (match.owner_id, match_company_key(match), match_title_key(match))
        url_key = (match.owner_id, match.application_url)
        if key in seen or url_key in seen:
            continue
        seen.update((key, url_key))
        unique.append(match)
    return unique


def lock_owners(conn: Any, owner_ids: Optional[List[int]]) -> None:
    if is_sqlite(conn):
        return
    for owner_id in sorted(set(owner_ids or [])):
        conn.execute(
            text("SELECT pg_advisory_xact_lock(:ns, :id)"),
            {"ns": OWNER_LOCK_NAMESPACE, "id": owner_id},
        )


def mark_jobs_matched(job_ids: List[int], conn: Any) -> None:
    if job_ids:
        conn.execute(
            text("UPDATE job_posting SET matched = true WHERE id IN :job_ids").bindparams(
                bindparam("job_ids", expanding=True)
            ),
            {"job_ids": list(job_ids)},
        )
