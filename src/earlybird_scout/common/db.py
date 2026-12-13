"""Database dialect helpers and SQLite/PostgreSQL portability utilities."""

from __future__ import annotations

import datetime
import hashlib
import json
from typing import Any, Iterable, Optional

from sqlalchemy import event, text
from sqlalchemy.engine import Connection, Engine

SQLITE_SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS ats_company (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        provider TEXT NOT NULL CHECK (provider IN ('greenhouse', 'lever', 'ashby')),
        board_token TEXT NOT NULL,
        discovered_via TEXT NOT NULL CHECK (discovered_via IN ('manual', 'seed', 'backfill', 'serp', 'jobspy')),
        company_name TEXT,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        last_polled_at TIMESTAMP,
        last_success_at TIMESTAMP,
        consecutive_failures INTEGER NOT NULL DEFAULT 0,
        active BOOLEAN NOT NULL DEFAULT 1,
        next_poll_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        claimed_until TIMESTAMP,
        unchanged_streak INTEGER NOT NULL DEFAULT 0,
        last_etag TEXT,
        last_fingerprint TEXT,
        UNIQUE (provider, board_token)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ats_company_next_poll_at ON ats_company (next_poll_at) WHERE active = 1",
    """
    CREATE TABLE IF NOT EXISTS job_posting (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        application_url TEXT NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        source TEXT NOT NULL DEFAULT 'unknown',
        title TEXT,
        normalized_title TEXT,
        location TEXT,
        is_remote BOOLEAN,
        date_posted TIMESTAMP,
        job_level TEXT,
        salary_low INTEGER,
        salary_high INTEGER,
        emails TEXT,
        application_provider TEXT,
        application_url_hash BLOB NOT NULL,
        source_url TEXT,
        company_name TEXT,
        company_industry TEXT,
        description TEXT,
        matched BOOLEAN DEFAULT 0,
        ats_provider TEXT,
        ats_board_token TEXT,
        ats_job_id TEXT,
        closed_at TIMESTAMP,
        content_hash TEXT,
        UNIQUE (application_url_hash)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_job_posting_matched_false ON job_posting (matched)",
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_job_posting_ats_provider_job_id ON job_posting (ats_provider, ats_job_id) WHERE ats_job_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_job_posting_ats_open_date_posted ON job_posting (date_posted DESC) WHERE source = 'ats_board' AND closed_at IS NULL",
    """
    CREATE TABLE IF NOT EXISTS search_profile (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        job_title TEXT NOT NULL,
        resume_text TEXT,
        exclude TEXT,
        level TEXT,
        remote_ok BOOLEAN NOT NULL DEFAULT 1,
        metros TEXT,
        related_titles TEXT NOT NULL DEFAULT '[]',
        active BOOLEAN NOT NULL DEFAULT 1,
        needs_backfill BOOLEAN NOT NULL DEFAULT 0,
        search_revision INTEGER NOT NULL DEFAULT 0,
        last_search_timestamp TIMESTAMP,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS job_match (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_posting_id INTEGER NOT NULL REFERENCES job_posting(id) ON DELETE CASCADE,
        search_profile_id INTEGER NOT NULL REFERENCES search_profile(id) ON DELETE CASCADE,
        application_url TEXT NOT NULL,
        application_url_hash BLOB NOT NULL,
        application_provider TEXT NOT NULL DEFAULT 'unknown',
        match_score REAL,
        match_detail TEXT,
        match_source TEXT,
        user_action TEXT CHECK (user_action IN ('saved', 'applied', 'dismissed')),
        user_action_at TIMESTAMP,
        match_feedback INTEGER CHECK (match_feedback IN (-1, 1)),
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE (application_url_hash, search_profile_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS job_match_profile_id_idx ON job_match (search_profile_id)",
    """
    CREATE TABLE IF NOT EXISTS job_posting_embedding (
        posting_id INTEGER PRIMARY KEY REFERENCES job_posting(id) ON DELETE CASCADE,
        model TEXT NOT NULL,
        dims INTEGER NOT NULL,
        vector BLOB NOT NULL,
        text_hash TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS search_embedding (
        search_profile_id INTEGER PRIMARY KEY REFERENCES search_profile(id) ON DELETE CASCADE,
        model TEXT NOT NULL,
        dims INTEGER NOT NULL,
        vector BLOB NOT NULL,
        text_hash TEXT NOT NULL,
        semantic_cutoff REAL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS jev_pair_score (
        resume_hash TEXT NOT NULL,
        posting_id INTEGER NOT NULL REFERENCES job_posting(id) ON DELETE CASCADE,
        question_version TEXT NOT NULL,
        posting_hash TEXT NOT NULL,
        score REAL NOT NULL,
        detail TEXT NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (resume_hash, posting_id, question_version)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS match_run (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        search_profile_id INTEGER REFERENCES search_profile(id) ON DELETE CASCADE,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        backfill BOOLEAN NOT NULL,
        matches INTEGER NOT NULL,
        error TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS match_run_profile_idx ON match_run (search_profile_id, id)",
    """
    CREATE TABLE IF NOT EXISTS related_title_cache (
        cache_key TEXT PRIMARY KEY,
        job_title TEXT NOT NULL,
        titles TEXT NOT NULL,
        model TEXT NOT NULL,
        levels TEXT NOT NULL DEFAULT '[]',
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ai_usage (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        service TEXT NOT NULL,
        purpose TEXT NOT NULL,
        provider TEXT NOT NULL,
        model TEXT,
        input_tokens INTEGER,
        output_tokens INTEGER,
        units INTEGER,
        cost_usd REAL NOT NULL,
        search_profile_id INTEGER,
        metadata TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS ai_usage_created_at_idx ON ai_usage (created_at)",
    "CREATE INDEX IF NOT EXISTS ai_usage_purpose_created_at_idx ON ai_usage (purpose, created_at)",
]


def is_sqlite(bind: Any) -> bool:
    if hasattr(bind, "dialect"):
        return bind.dialect.name == "sqlite"
    if hasattr(bind, "bind") and hasattr(bind.bind, "dialect"):
        return bind.bind.dialect.name == "sqlite"
    if hasattr(bind, "get_bind"):
        return bind.get_bind().dialect.name == "sqlite"
    return False


def url_hash(url: str) -> bytes:
    return hashlib.sha256((url or "").encode("utf-8")).digest()


def utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def configure_sqlite_engine(engine: Engine) -> None:
    if engine.dialect.name != "sqlite":
        return

    @event.listens_for(engine, "connect")
    def _set_sqlite_pragmas(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=5000")
        cursor.close()


def ensure_sqlite_schema(bind: Engine | Connection) -> None:
    if not is_sqlite(bind):
        return
    if isinstance(bind, Engine):
        with bind.begin() as conn:
            for stmt in SQLITE_SCHEMA_STATEMENTS:
                conn.execute(text(stmt))
    else:
        for stmt in SQLITE_SCHEMA_STATEMENTS:
            bind.execute(text(stmt))


def parse_list(val: Any) -> Optional[list[str]]:
    if val is None:
        return None
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return []
        try:
            parsed = json.loads(s)
            if isinstance(parsed, list):
                return [str(x) for x in parsed]
        except json.JSONDecodeError:
            return [part.strip() for part in s.split(",") if part.strip()]
    return list(val)


def parse_json(val: Any) -> Any:
    if val is None or isinstance(val, (dict, list)):
        return val
    if isinstance(val, str):
        try:
            return json.loads(val)
        except json.JSONDecodeError:
            return val
    return val


def dump_list_param(bind: Any, val: Optional[Iterable[str]]) -> Any:
    if val is None:
        return None
    items = list(val)
    return json.dumps(items) if is_sqlite(bind) else items


def dump_json_param(bind: Any, val: Any) -> Optional[str]:
    if val is None:
        return None
    return json.dumps(val)
