import datetime
from dataclasses import dataclass
from typing import List, Optional

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Computed,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    LargeBinary,
    PrimaryKeyConstraint,
    REAL,
    SmallInteger,
    Text,
    UniqueConstraint,
    desc,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, MappedAsDataclass, mapped_column


class Base(MappedAsDataclass, DeclarativeBase):
    pass


@dataclass
class AtsCompany(Base):
    __tablename__ = "ats_company"
    __table_args__ = (
        CheckConstraint(
            "provider IN ('greenhouse','lever','ashby')",
            name="ats_company_provider_check",
        ),
        CheckConstraint(
            "discovered_via IN ('manual','seed','backfill','serp','jobspy')",
            name="ats_company_discovered_via_check",
        ),
        PrimaryKeyConstraint("id", name="ats_company_pkey"),
        UniqueConstraint(
            "provider", "board_token", name="ats_company_provider_board_token_key"
        ),
        Index(
            "idx_ats_company_next_poll_at",
            "next_poll_at",
            postgresql_where=text("active"),
        ),
    )

    id: Mapped[int] = mapped_column(
        Integer, Identity(always=True), primary_key=True, init=False
    )
    provider: Mapped[str] = mapped_column(Text)
    board_token: Mapped[str] = mapped_column(Text)
    discovered_via: Mapped[str] = mapped_column(Text)
    company_name: Mapped[Optional[str]] = mapped_column(Text, default=None)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("CURRENT_TIMESTAMP"), init=False
    )
    last_polled_at: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(True), default=None
    )
    last_success_at: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(True), default=None
    )
    consecutive_failures: Mapped[int] = mapped_column(
        Integer, server_default=text("0"), init=False
    )
    active: Mapped[bool] = mapped_column(
        Boolean, server_default=text("true"), init=False
    )
    next_poll_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("now()"), init=False
    )
    claimed_until: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(True), default=None
    )
    unchanged_streak: Mapped[int] = mapped_column(
        Integer, server_default=text("0"), init=False
    )
    last_etag: Mapped[Optional[str]] = mapped_column(Text, default=None)
    last_fingerprint: Mapped[Optional[str]] = mapped_column(Text, default=None)


@dataclass
class JobPosting(Base):
    __tablename__ = "job_posting"
    __table_args__ = (
        PrimaryKeyConstraint("id", name="job_posting_pkey"),
        UniqueConstraint(
            "application_url_hash", name="job_posting_application_url_hash_key"
        ),
        Index("idx_job_posting_matched_false", "matched"),
        Index(
            "uq_job_posting_ats_provider_job_id",
            "ats_provider",
            "ats_job_id",
            unique=True,
            postgresql_where=text("ats_job_id IS NOT NULL"),
        ),
        Index(
            "idx_job_posting_ats_open_date_posted",
            desc("date_posted"),
            postgresql_where=text("source = 'ats_board' AND closed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(
        Integer, Identity(always=True), primary_key=True, init=False
    )
    application_url: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("CURRENT_TIMESTAMP"), init=False
    )
    updated_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("CURRENT_TIMESTAMP"), init=False
    )
    source: Mapped[str] = mapped_column(Text, server_default=text("'unknown'::text"))
    title: Mapped[Optional[str]] = mapped_column(Text, default=None)
    normalized_title: Mapped[Optional[str]] = mapped_column(Text, default=None)
    location: Mapped[Optional[str]] = mapped_column(Text, default=None)
    is_remote: Mapped[Optional[bool]] = mapped_column(Boolean, default=None)
    date_posted: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime, default=None
    )
    job_level: Mapped[Optional[str]] = mapped_column(Text, default=None)
    salary_low: Mapped[Optional[int]] = mapped_column(Integer, default=None)
    salary_high: Mapped[Optional[int]] = mapped_column(Integer, default=None)
    emails: Mapped[Optional[str]] = mapped_column(Text, default=None)
    application_provider: Mapped[Optional[str]] = mapped_column(Text, default=None)
    application_url_hash: Mapped[Optional[bytes]] = mapped_column(
        LargeBinary,
        Computed("digest(application_url, 'sha256'::text)", persisted=True),
        init=False,
    )
    source_url: Mapped[Optional[str]] = mapped_column(Text, default=None)
    company_name: Mapped[Optional[str]] = mapped_column(Text, default=None)
    company_industry: Mapped[Optional[str]] = mapped_column(Text, default=None)
    description: Mapped[Optional[str]] = mapped_column(Text, default=None)
    matched: Mapped[Optional[bool]] = mapped_column(
        Boolean, server_default=text("false"), init=False
    )
    ats_provider: Mapped[Optional[str]] = mapped_column(Text, default=None)
    ats_board_token: Mapped[Optional[str]] = mapped_column(Text, default=None)
    ats_job_id: Mapped[Optional[str]] = mapped_column(Text, default=None)
    closed_at: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(True), default=None
    )
    content_hash: Mapped[Optional[str]] = mapped_column(Text, default=None)


@dataclass
class SearchProfile(Base):
    __tablename__ = "search_profile"
    __table_args__ = (PrimaryKeyConstraint("id", name="search_profile_pkey"),)

    id: Mapped[int] = mapped_column(
        Integer, Identity(always=True), primary_key=True, init=False
    )
    name: Mapped[str] = mapped_column(Text)
    job_title: Mapped[str] = mapped_column(Text)
    resume_text: Mapped[Optional[str]] = mapped_column(Text, default=None)
    exclude: Mapped[Optional[str]] = mapped_column(Text, default=None)
    level: Mapped[Optional[str]] = mapped_column(Text, default=None)
    remote_ok: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true")
    )
    metros: Mapped[Optional[List[str]]] = mapped_column(ARRAY(Text), default=None)
    related_titles: Mapped[List[str]] = mapped_column(
        ARRAY(Text),
        nullable=False,
        server_default=text("'{}'::text[]"),
        default_factory=list,
    )
    active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    needs_backfill: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    search_revision: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    last_search_timestamp: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(True), default=None
    )
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("now()"), init=False
    )
    updated_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("now()"), init=False
    )


@dataclass
class JobMatch(Base):
    __tablename__ = "job_match"
    __table_args__ = (
        PrimaryKeyConstraint("id", name="job_match_pkey"),
        UniqueConstraint(
            "application_url_hash",
            "search_profile_id",
            name="job_match_url_hash_profile_key",
        ),
        CheckConstraint(
            "user_action IN ('saved', 'applied', 'dismissed')",
            name="job_match_user_action_check",
        ),
        CheckConstraint(
            "match_feedback IN (-1, 1)", name="job_match_feedback_check"
        ),
        Index("job_match_profile_id_idx", "search_profile_id"),
    )

    id: Mapped[int] = mapped_column(
        Integer, Identity(always=True), primary_key=True, init=False
    )
    job_posting_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("job_posting.id", ondelete="CASCADE")
    )
    search_profile_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("search_profile.id", ondelete="CASCADE")
    )
    application_url: Mapped[str] = mapped_column(Text)
    application_url_hash: Mapped[Optional[bytes]] = mapped_column(
        LargeBinary,
        Computed("digest(application_url, 'sha256'::text)", persisted=True),
        init=False,
    )
    application_provider: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("'unknown'::text"), default="unknown"
    )
    match_score: Mapped[Optional[float]] = mapped_column(REAL, default=None)
    match_detail: Mapped[Optional[dict]] = mapped_column(JSONB, default=None)
    match_source: Mapped[Optional[List[str]]] = mapped_column(ARRAY(Text), default=None)
    user_action: Mapped[Optional[str]] = mapped_column(Text, default=None)
    user_action_at: Mapped[Optional[datetime.datetime]] = mapped_column(
        DateTime(True), default=None
    )
    match_feedback: Mapped[Optional[int]] = mapped_column(SmallInteger, default=None)
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("now()"), init=False
    )
    updated_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("now()"), init=False
    )


@dataclass
class RelatedTitleCache(Base):
    __tablename__ = "related_title_cache"

    cache_key: Mapped[str] = mapped_column(Text, primary_key=True)
    job_title: Mapped[str] = mapped_column(Text)
    titles: Mapped[List[str]] = mapped_column(ARRAY(Text))
    model: Mapped[str] = mapped_column(Text)
    levels: Mapped[List[str]] = mapped_column(
        ARRAY(Text), server_default=text("'{}'::text[]"), default_factory=list
    )
    created_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("now()"), init=False
    )
    updated_at: Mapped[datetime.datetime] = mapped_column(
        DateTime(True), server_default=text("now()"), init=False
    )
