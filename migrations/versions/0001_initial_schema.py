"""Initial Earlybird Scout schema: ATS ingestion, search profiles, semantic matching."""

from alembic import op

from earlybird_scout.common.db import SQLITE_SCHEMA_STATEMENTS

revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    if op.get_bind().dialect.name == "sqlite":
        for stmt in SQLITE_SCHEMA_STATEMENTS:
            op.execute(stmt)
        return
    op.execute(
        """
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE ats_company (
    id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider text NOT NULL CHECK (provider IN ('greenhouse', 'lever', 'ashby')),
    board_token text NOT NULL,
    discovered_via text NOT NULL CHECK (discovered_via IN ('manual', 'seed', 'backfill', 'serp', 'jobspy')),
    company_name text,
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_polled_at timestamptz,
    last_success_at timestamptz,
    consecutive_failures int NOT NULL DEFAULT 0,
    active boolean NOT NULL DEFAULT true,
    next_poll_at timestamptz NOT NULL DEFAULT now(),
    claimed_until timestamptz,
    unchanged_streak int NOT NULL DEFAULT 0,
    last_etag text,
    last_fingerprint text,
    UNIQUE (provider, board_token)
);
CREATE INDEX idx_ats_company_next_poll_at ON ats_company (next_poll_at) WHERE active;

CREATE TABLE job_posting (
    id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    application_url text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source text NOT NULL DEFAULT 'unknown',
    title text,
    normalized_title text,
    location text,
    is_remote boolean,
    date_posted timestamp,
    job_level text,
    salary_low int,
    salary_high int,
    emails text,
    application_provider text,
    application_url_hash bytea GENERATED ALWAYS AS (digest(application_url, 'sha256'::text)) STORED,
    source_url text,
    company_name text,
    company_industry text,
    description text,
    matched boolean DEFAULT false,
    ats_provider text,
    ats_board_token text,
    ats_job_id text,
    closed_at timestamptz,
    content_hash text,
    UNIQUE (application_url_hash)
);
CREATE INDEX idx_job_posting_matched_false ON job_posting (matched);
CREATE UNIQUE INDEX uq_job_posting_ats_provider_job_id
    ON job_posting (ats_provider, ats_job_id) WHERE ats_job_id IS NOT NULL;
CREATE INDEX idx_job_posting_ats_open_date_posted
    ON job_posting (date_posted DESC) WHERE source = 'ats_board' AND closed_at IS NULL;

CREATE TABLE search_profile (
    id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL,
    job_title text NOT NULL,
    resume_text text,
    exclude text,
    level text,
    remote_ok boolean NOT NULL DEFAULT true,
    metros text[],
    related_titles text[] NOT NULL DEFAULT '{}',
    active boolean NOT NULL DEFAULT true,
    needs_backfill boolean NOT NULL DEFAULT false,
    search_revision int NOT NULL DEFAULT 0,
    last_search_timestamp timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE job_match (
    id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_posting_id int NOT NULL REFERENCES job_posting(id) ON DELETE CASCADE,
    search_profile_id int NOT NULL REFERENCES search_profile(id) ON DELETE CASCADE,
    application_url text NOT NULL,
    application_url_hash bytea GENERATED ALWAYS AS (digest(application_url, 'sha256'::text)) STORED,
    application_provider text NOT NULL DEFAULT 'unknown',
    match_score real,
    match_detail jsonb,
    match_source text[],
    user_action text CHECK (user_action IN ('saved', 'applied', 'dismissed')),
    user_action_at timestamptz,
    match_feedback smallint CHECK (match_feedback IN (-1, 1)),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (application_url_hash, search_profile_id)
);
CREATE INDEX job_match_profile_id_idx ON job_match (search_profile_id);

CREATE TABLE job_posting_embedding (
    posting_id int PRIMARY KEY REFERENCES job_posting(id) ON DELETE CASCADE,
    model text NOT NULL,
    dims int NOT NULL,
    vector bytea NOT NULL,
    text_hash text NOT NULL
);

CREATE TABLE search_embedding (
    search_profile_id int PRIMARY KEY REFERENCES search_profile(id) ON DELETE CASCADE,
    model text NOT NULL,
    dims int NOT NULL,
    vector bytea NOT NULL,
    text_hash text NOT NULL,
    semantic_cutoff real
);

CREATE TABLE jev_pair_score (
    resume_hash text NOT NULL,
    posting_id int NOT NULL REFERENCES job_posting(id) ON DELETE CASCADE,
    question_version text NOT NULL,
    posting_hash text NOT NULL,
    score real NOT NULL,
    detail jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (resume_hash, posting_id, question_version)
);

CREATE TABLE match_run (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    search_profile_id int REFERENCES search_profile(id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    backfill boolean NOT NULL,
    matches int NOT NULL,
    error text
);
CREATE INDEX match_run_profile_idx ON match_run (search_profile_id, id);

CREATE TABLE related_title_cache (
    cache_key text PRIMARY KEY,
    job_title text NOT NULL,
    titles text[] NOT NULL,
    model text NOT NULL,
    levels text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ai_usage (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    service text NOT NULL,
    purpose text NOT NULL,
    provider text NOT NULL,
    model text,
    input_tokens int,
    output_tokens int,
    units int,
    cost_usd numeric(12,6) NOT NULL,
    search_profile_id int,
    metadata jsonb
);
CREATE INDEX ai_usage_created_at_idx ON ai_usage (created_at);
CREATE INDEX ai_usage_purpose_created_at_idx ON ai_usage (purpose, created_at);
"""
    )


def downgrade() -> None:
    cascade = "" if op.get_bind().dialect.name == "sqlite" else " CASCADE"
    for table in [
        "ai_usage",
        "related_title_cache",
        "match_run",
        "jev_pair_score",
        "search_embedding",
        "job_posting_embedding",
        "job_match",
        "search_profile",
        "job_posting",
        "ats_company",
    ]:
        op.execute(f"DROP TABLE IF EXISTS {table}{cascade}")
