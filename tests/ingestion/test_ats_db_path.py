import os
import threading
import time
from datetime import datetime
from unittest import mock

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from earlybird_scout.ingestion import ats_boards
from earlybird_scout.ingestion.ats_boards import (
    BoardFetchResult,
    Company,
    MappedJob,
    Outcome,
    UnchangedBatch,
    content_hash,
    poll_due_boards,
    process_company,
    upsert_board_jobs,
)

TEST_DB_URL = os.getenv("TEST_DATABASE_URL")
ASHBY_TOKEN = "deaa6ad2-d184-436b-b69e-17f761da1d94"


@pytest.fixture(scope="module")
def engine():
    if not TEST_DB_URL:
        pytest.skip("TEST_DATABASE_URL not set")
    assert any(h in TEST_DB_URL for h in ("localhost", "127.0.0.1")), "scratch DB only"
    return create_engine(TEST_DB_URL, pool_size=8, max_overflow=0)


@pytest.fixture
def db(engine):
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE job_posting, ats_company RESTART IDENTITY CASCADE"))
    session = sessionmaker(bind=engine, expire_on_commit=False)()
    yield session
    session.close()


def _job(job_id, token="acme", provider="greenhouse", **overrides):
    fields = dict(
        ats_provider=provider,
        ats_board_token=token,
        ats_job_id=job_id,
        title=f"Engineer {job_id}",
        application_url=f"https://boards.greenhouse.io/{token}/jobs/{job_id}",
        application_provider=provider,
        is_remote=False,
        company_name="Acme",
        location="NYC",
        description=f"description {job_id}",
        salary_low=100,
        salary_high=200,
        # upsert_board_jobs skips undated jobs (#60); every DB test needs a date
        date_posted=datetime(2026, 10, 1),
    )
    fields.update(overrides)
    return MappedJob(**fields)


def _rows(db, provider="greenhouse"):
    return {
        r.ats_job_id: r
        for r in db.execute(
            text("SELECT * FROM job_posting WHERE ats_provider = :p"), {"p": provider}
        )
    }


class TestContentHash:
    def test_changes_with_any_compared_field(self):
        base = content_hash(_job("1"))
        assert content_hash(_job("1")) == base
        for change in (
            {"title": "Other"}, {"description": "x"}, {"location": "SF"},
            {"is_remote": True}, {"salary_high": 300}, {"date_posted": datetime(2026, 1, 1)},
            {"company_name": "Other"},
        ):
            assert content_hash(_job("1", **change)) != base


class TestHashSkip:
    def test_unchanged_jobs_are_not_sent(self, db):
        jobs = [_job(str(i)) for i in range(5)]
        assert upsert_board_jobs(db, "greenhouse", "acme", jobs) == (5, 5)
        db.commit()
        with mock.patch.object(
            db, "execute", wraps=db.execute
        ) as spy:
            assert upsert_board_jobs(db, "greenhouse", "acme", jobs) == (0, 0)
        statements = [c.args[0] for c in spy.call_args_list]
        assert ats_boards._UPSERT_JOBS_SQL not in statements

    def test_only_changed_and_new_jobs_are_sent(self, db):
        jobs = [_job(str(i)) for i in range(5)]
        upsert_board_jobs(db, "greenhouse", "acme", jobs)
        db.commit()
        jobs[2] = _job("2", description="edited")
        jobs.append(_job("9"))
        with mock.patch.object(db, "execute", wraps=db.execute) as spy:
            assert upsert_board_jobs(db, "greenhouse", "acme", jobs) == (2, 1)
        sent = next(
            c.args[1]["ats_job_ids"]
            for c in spy.call_args_list
            if c.args[0] is ats_boards._UPSERT_JOBS_SQL
        )
        assert sorted(sent) == ["2", "9"]
        assert _rows(db)["2"].description == "edited"

    def test_closed_job_that_reappears_is_reopened_despite_equal_hash(self, db):
        job = _job("1")
        upsert_board_jobs(db, "greenhouse", "acme", [job])
        db.execute(text("UPDATE job_posting SET closed_at = now()"))
        db.commit()
        assert upsert_board_jobs(db, "greenhouse", "acme", [job]) == (1, 0)
        assert _rows(db)["1"].closed_at is None

    def test_legacy_null_hash_is_sent_once_then_skipped(self, db):
        job = _job("1")
        upsert_board_jobs(db, "greenhouse", "acme", [job])
        db.execute(text("UPDATE job_posting SET content_hash = NULL"))
        db.commit()
        assert upsert_board_jobs(db, "greenhouse", "acme", [job]) == (1, 0)
        db.commit()
        assert _rows(db)["1"].content_hash == content_hash(job)
        assert upsert_board_jobs(db, "greenhouse", "acme", [job]) == (0, 0)


def _add_company(db, token="acme", provider="greenhouse"):
    db.execute(
        text(
            "INSERT INTO ats_company (provider, board_token, discovered_via, claimed_until)"
            " VALUES (:p, :t, 'manual', now() + interval '10 minutes')"
        ),
        {"p": provider, "t": token},
    )
    db.commit()
    row = db.execute(
        text("SELECT id FROM ats_company WHERE board_token = :t"), {"t": token}
    ).one()
    return Company(row.id, provider, token, "Acme")


def _result(company, jobs):
    return BoardFetchResult(
        company.provider, company.board_token, outcome=Outcome.OK,
        fetched=len(jobs), mapped=jobs, fingerprint="fp",
    )


class TestClosureWithPartialSends:
    def test_unchanged_jobs_stay_open_and_vanished_ones_close(self, db):
        company = _add_company(db)
        first = [_job(str(i)) for i in range(5)]
        process_company(db, company, _result(company, first), UnchangedBatch())

        second = [_job("0", description="edited"), *first[1:4]]
        counts = process_company(db, company, _result(company, second), UnchangedBatch())
        assert (counts["upserted"], counts["inserted"], counts["closed"]) == (1, 0, 1)
        open_ids = {i for i, r in _rows(db).items() if r.closed_at is None}
        assert open_ids == {"0", "1", "2", "3"}
        assert _rows(db)["0"].description == "edited"

    def test_nothing_sent_still_closes_vanished(self, db):
        company = _add_company(db)
        jobs = [_job(str(i)) for i in range(3)]
        process_company(db, company, _result(company, jobs), UnchangedBatch())
        counts = process_company(db, company, _result(company, jobs[:2]), UnchangedBatch())
        assert (counts["upserted"], counts["closed"]) == (0, 1)
        assert _rows(db)["2"].closed_at is not None


class TestUrlConflictAdoption:
    def _legacy(self, db, job, ats_job_id, source="google", provider="ashby"):
        db.execute(
            text(
                """
                INSERT INTO job_posting (title, normalized_title, application_url,
                    application_provider, source, ats_provider, ats_board_token, ats_job_id)
                VALUES (:title, :title, :url, :provider, :source, :ats_provider, :token, :job_id)
                """
            ),
            {
                "title": job.title, "url": job.application_url, "provider": provider,
                "source": source, "ats_provider": provider if ats_job_id else None,
                "token": job.ats_board_token if ats_job_id else None, "job_id": ats_job_id,
            },
        )
        db.commit()

    def _ashby(self, job_id):
        return _job(
            job_id, token=ASHBY_TOKEN, provider="ashby",
            application_url=f"https://jobs.ashbyhq.com/{ASHBY_TOKEN}/{job_id}",
        )

    def test_row_whose_job_id_is_the_board_token_is_adopted(self, db):
        job = self._ashby("94f5cf53-6471-4d81-80e4-6f5db61b7553")
        self._legacy(db, job, ASHBY_TOKEN)
        assert upsert_board_jobs(db, "ashby", ASHBY_TOKEN, [job]) == (1, 0)
        db.commit()
        rows = db.execute(
            text("SELECT * FROM job_posting WHERE application_url = :u"),
            {"u": job.application_url},
        ).all()
        assert len(rows) == 1
        assert rows[0].ats_job_id == job.ats_job_id
        assert rows[0].content_hash == content_hash(job)

    def test_row_with_null_keys_is_adopted(self, db):
        job = self._ashby("11111111-6471-4d81-80e4-6f5db61b7553")
        self._legacy(db, job, None)
        assert upsert_board_jobs(db, "ashby", ASHBY_TOKEN, [job]) == (1, 0)
        assert db.execute(text("SELECT count(*) FROM job_posting")).scalar() == 1

    def test_closed_conflicting_row_is_reopened(self, db):
        job = self._ashby("94f5cf53-6471-4d81-80e4-6f5db61b7553")
        self._legacy(db, job, ASHBY_TOKEN)
        db.execute(text("UPDATE job_posting SET closed_at = now()"))
        db.commit()
        upsert_board_jobs(db, "ashby", ASHBY_TOKEN, [job])
        assert _rows(db, "ashby")[job.ats_job_id].closed_at is None

    def test_does_not_steal_a_key_already_held_by_another_row(self, db):
        job = self._ashby("94f5cf53-6471-4d81-80e4-6f5db61b7553")
        holder = self._ashby(job.ats_job_id)
        holder.application_url += "?alt=1"
        upsert_board_jobs(db, "ashby", ASHBY_TOKEN, [holder])
        db.commit()
        self._legacy(db, job, ASHBY_TOKEN)
        upsert_board_jobs(db, "ashby", ASHBY_TOKEN, [job, holder])
        db.commit()
        assert db.execute(text("SELECT count(*) FROM job_posting")).scalar() == 2
        legacy = db.execute(
            text("SELECT ats_job_id FROM job_posting WHERE application_url = :u"),
            {"u": job.application_url},
        ).scalar()
        assert legacy == ASHBY_TOKEN


class TestParallelWriters:
    def _boards(self, db, n):
        for i in range(n):
            db.execute(
                text(
                    "INSERT INTO ats_company (provider, board_token, discovered_via)"
                    " VALUES ('greenhouse', :t, 'manual')"
                ),
                {"t": f"board{i}"},
            )
        db.commit()
        rows = db.execute(text("SELECT id, board_token FROM ats_company")).all()
        return {r.board_token: r.id for r in rows}

    def test_each_board_is_processed_once_with_capped_writer_concurrency(self, db, engine):
        n = 40
        self._boards(db, n)
        lock = threading.Lock()
        active = peak = 0
        processed = []
        real_process = ats_boards.process_company

        def fake_fetch(company):
            jobs = [
                _job(f"{company.board_token}-{i}", token=company.board_token)
                for i in range(20)
            ]
            return _result(company, jobs)

        def tracking_process(session, company, result, unchanged):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
                processed.append(company.board_token)
            time.sleep(0.01)
            try:
                return real_process(session, company, result, unchanged)
            finally:
                with lock:
                    active -= 1

        with mock.patch.object(ats_boards, "fetch_and_map_board", fake_fetch), \
                mock.patch.object(ats_boards, "process_company", tracking_process):
            summary = poll_due_boards(
                db, concurrency=12, budget_seconds=60, claim_batch=10, db_writers=4
            )
        assert summary["processed"] == n
        assert sorted(processed) == sorted(f"board{i}" for i in range(n))
        assert 1 < peak <= 4
        assert db.execute(text("SELECT count(*) FROM job_posting")).scalar() == n * 20
        assert db.execute(
            text("SELECT count(*) FROM ats_company WHERE claimed_until IS NOT NULL")
        ).scalar() == 0
        assert summary["jobs_inserted"] == n * 20

    def test_writer_failure_on_one_board_does_not_stop_the_run(self, db):
        self._boards(db, 6)

        def fake_fetch(company):
            return _result(company, [_job(company.board_token, token=company.board_token)])

        real_process = ats_boards.process_company

        def flaky(session, company, result, unchanged):
            if company.board_token == "board3":
                raise RuntimeError("boom")
            return real_process(session, company, result, unchanged)

        with mock.patch.object(ats_boards, "fetch_and_map_board", fake_fetch), \
                mock.patch.object(ats_boards, "process_company", flaky):
            summary = poll_due_boards(db, concurrency=4, budget_seconds=60, db_writers=2)
        assert summary["processed"] == 6
        assert db.execute(text("SELECT count(*) FROM job_posting")).scalar() == 5

