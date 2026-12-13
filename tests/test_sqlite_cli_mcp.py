"""End-to-end SQLite tests for Earlybird Scout ingestion, matcher adapter, CLI, and MCP tools."""

from datetime import datetime, timezone

from sqlalchemy.orm import sessionmaker

from earlybird_scout import cli, mcp_server
from earlybird_scout.common.config import get_engine
from earlybird_scout.ingestion.ats_boards import (
    MappedJob,
    backlog_counts,
    claim_companies,
    close_vanished_jobs,
    release_companies,
    upsert_board_jobs,
)
from earlybird_scout.matcher.adapters import EarlybirdScoutAdapter
from earlybird_scout.matcher.types import MatchResult


def test_sqlite_end_to_end_cli_ingestion_and_matcher(tmp_path, monkeypatch):
    db_file = tmp_path / "scout.db"
    db_url = f"sqlite:///{db_file}"
    monkeypatch.setenv("DATABASE_URL", db_url)

    engine = get_engine(db_url=db_url)
    assert db_file.exists()

    # Profile CRUD via MCP / CLI
    prof = mcp_server.upsert_profile(
        name="Data Infra",
        job_title="Senior Data Engineer",
        resume_text="Built PySpark and Databricks pipelines for 45M patients.",
        level="senior,staff",
        metros=["nyc", "sf"],
        remote_ok=True,
    )
    assert prof["id"] == 1
    assert prof["metros"] == ["nyc", "sf"]
    assert len(cli.list_profiles(engine=engine)) == 1

    # Add boards by URL
    added = cli.add_boards(
        [
            "https://job-boards.greenhouse.io/databricks",
            "https://jobs.ashbyhq.com/modal",
            "https://example.com/not-an-ats",
        ],
        engine=engine,
    )
    assert added["added"] == 2
    assert added["invalid"] == ["https://example.com/not-an-ats"]
    assert len(cli.list_boards(engine=engine)) == 2

    # Claim, release, backlog, upsert, and close vanished jobs on SQLite
    Session = sessionmaker(bind=engine)
    with Session() as session:
        due, overdue = backlog_counts(session)
        assert due >= 0 and overdue >= 0
        claimed = claim_companies(session, limit=2)
        assert len(claimed) == 2
        release_companies(session, claimed)

        now = datetime.now(timezone.utc)
        jobs = [
            MappedJob(
                ats_provider="ashby",
                ats_board_token="modal",
                ats_job_id="101",
                title="Senior Data Infrastructure Engineer",
                company_name="Modal",
                location="Remote - US",
                is_remote=True,
                application_url="https://jobs.ashbyhq.com/modal/101",
                application_provider="ashby",
                description="Build distributed data pipelines in Python and Spark.",
                date_posted=now,
                salary_low=200000,
                salary_high=260000,
            ),
            MappedJob(
                ats_provider="ashby",
                ats_board_token="modal",
                ats_job_id="102",
                title="Staff Platform Engineer",
                company_name="Modal",
                location="New York, NY",
                is_remote=False,
                application_url="https://jobs.ashbyhq.com/modal/102",
                application_provider="ashby",
                description="Own Kubernetes and GPU scheduling.",
                date_posted=now,
            ),
        ]
        upserted, inserted = upsert_board_jobs(session, "ashby", "modal", jobs)
        assert upserted == 2 and inserted == 2
        session.commit()

        # Idempotent re-upsert skips unchanged rows
        upserted2, inserted2 = upsert_board_jobs(session, "ashby", "modal", jobs)
        assert upserted2 == 0 and inserted2 == 0

        # Closing vanished jobs marks 102 closed
        closed = close_vanished_jobs(session, "ashby", "modal", {"101"}, now)
        assert closed == 1
        session.commit()

    # Matcher adapter on SQLite
    adapter = EarlybirdScoutAdapter()
    with engine.begin() as conn:
        searches = adapter.load_searches(conn)
        assert len(searches) == 1
        assert searches[0]["metros"] == ["nyc", "sf"]
        written = adapter.write_matches(
            conn,
            [
                MatchResult(
                    job_id=1,
                    owner_id=prof["id"],
                    search_id=prof["id"],
                    application_url="https://jobs.ashbyhq.com/modal/101",
                    application_provider="ashby",
                    company_name="Modal",
                    title="Senior Data Infrastructure Engineer",
                    match_score=0.91,
                    match_source=["semantic"],
                    match_detail={"probabilities": {"fit": 0.91}},
                    search_levels="senior,staff",
                    search_title="Senior Data Engineer",
                )
            ],
        )
        assert written == 1

    # List & mark matches via MCP tools
    unseen = mcp_server.list_matches(only_unseen=True)
    assert len(unseen) == 1
    assert unseen[0]["title"] == "Senior Data Infrastructure Engineer"
    assert unseen[0]["match_score"] == 0.91

    marked = mcp_server.mark_match(unseen[0]["id"], "saved")
    assert marked["user_action"] == "saved"
    assert mcp_server.list_matches(only_unseen=True) == []

    stats = mcp_server.get_stats()
    assert stats["boards"] == 2
    assert stats["open_postings"] == 1
    assert stats["saved"] == 1
