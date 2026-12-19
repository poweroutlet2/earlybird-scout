from typing import Any, Callable, List, Optional

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine

from earlybird_scout.common.company import company_key
from earlybird_scout.common.config import get_engine
from earlybird_scout.common.db import is_sqlite, parse_list
from earlybird_scout.matcher.filters import split_csv
from earlybird_scout.matcher.match_strength import match_tier
from earlybird_scout.matcher.types import MatchResult, SearchMatchData

OWNER_LOCK_NAMESPACE = 81723

engine = get_engine(pool_size=10, max_overflow=20)
_adapter = None
_engine_provider: Optional[Callable[[], Engine]] = None


def get_adapter():
    global _adapter
    if _adapter is None:
        from earlybird_scout.matcher.adapters import EarlybirdScoutAdapter

        _adapter = EarlybirdScoutAdapter()
    return _adapter


def get_engine_instance() -> Any:
    if _engine_provider is not None:
        return _engine_provider()
    return engine


def configure(
    engine: Any = None,
    adapter: Any = None,
    engine_provider: Optional[Callable[[], Engine]] = None,
) -> None:
    """Point the matcher at another database engine, engine provider, and/or adapter."""
    global _adapter, _engine_provider
    if engine is not None:
        globals()["engine"] = engine
    if adapter is not None:
        _adapter = adapter
    if engine_provider is not None:
        _engine_provider = engine_provider


def search_to_match_data(search: Any) -> SearchMatchData:
    getter = search.get if isinstance(search, dict) else lambda k, d=None: getattr(search, k, d)
    owner_id = getter("owner_id")
    if owner_id is None:
        owner_id = getter("user_id", 0)
    search_id = getter("search_id")
    if search_id is None:
        search_id = getter("id")
    data: SearchMatchData = {
        "owner_id": owner_id,
        "job_title": getter("job_title") or "",
        "exclude": split_csv(getter("exclude")),
        "level": split_csv(getter("level")),
        "remote_ok": bool(getter("remote_ok", True)),
        "metros": parse_list(getter("metros")),
    }
    if search_id is not None:
        data["search_id"] = search_id
    return data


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
    """Keep scored tier 1-2 matches, one per owner+company+title and owner+URL."""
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
