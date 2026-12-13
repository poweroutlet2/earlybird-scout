import os
import threading
from datetime import datetime, timedelta, timezone
from unittest import mock

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from earlybird_scout.ingestion import ats_boards, config
from earlybird_scout.ingestion.ats_boards import (
    _poll_backoff,
    BoardFetchResult,
    Company,
    Outcome,
    UnchangedBatch,
    backlog_counts,
    claim_companies,
    map_ashby_job,
    next_poll_schedule,
    poll_due_boards,
    process_company,
    release_companies,
)
from earlybird_scout.ingestion.boards import upsert_ats_companies
from earlybird_scout.ingestion.utils import AtsJobRef

HOUR = 3600


def no_jitter():
    return 0.5


def _hours(delay):
    return delay.total_seconds() / HOUR


class TestNextPollSchedule:
    def test_changed_resets_streak(self):
        delay, streak = _poll_backoff(Outcome.OK, 4, 0, no_jitter)
        assert (_hours(delay), streak) == (2, 0)

    @pytest.mark.parametrize(
        "outcome", [Outcome.UNCHANGED_304, Outcome.UNCHANGED_FINGERPRINT]
    )
    def test_unchanged_backs_off_to_cap(self, outcome):
        hours, streak = [], 0
        for _ in range(8):
            delay, streak = _poll_backoff(outcome, streak, 0, no_jitter)
            hours.append(_hours(delay))
        assert hours == [4, 8, 16, 32, 64, 72, 72, 72]
        assert streak == 8

    def test_invalid_is_weekly_and_keeps_streak(self):
        delay, streak = _poll_backoff(Outcome.INVALID, 3, 1, no_jitter)
        assert (_hours(delay), streak) == (168, 3)

    def test_failure_backs_off_with_consecutive_failures_and_caps(self):
        hours = [
            _hours(_poll_backoff(Outcome.FAILED, 0, n, no_jitter)[0])
            for n in range(7)
        ]
        assert hours == [1, 2, 4, 8, 16, 24, 24]
        assert _hours(_poll_backoff(Outcome.FAILED, 0, 10_000, no_jitter)[0]) == 24

    @pytest.mark.parametrize("outcome", list(Outcome))
    def test_jitter_stays_within_ten_percent(self, outcome):
        base = _hours(_poll_backoff(outcome, 2, 2, no_jitter)[0])
        low = _hours(_poll_backoff(outcome, 2, 2, lambda: 0.0)[0])
        high = _hours(_poll_backoff(outcome, 2, 2, lambda: 1.0)[0])
        assert low == pytest.approx(base * (1 - config.POLL_JITTER))
        assert high == pytest.approx(base * (1 + config.POLL_JITTER))


class TestBusinessPollSchedule:
    @pytest.mark.parametrize("outcome", [Outcome.UNCHANGED_304, Outcome.UNCHANGED_FINGERPRINT])
    @pytest.mark.parametrize("hour", [8, 12, 19])
    def test_business_hours_cap_applies_after_jitter(self, outcome, hour):
        from zoneinfo import ZoneInfo
        now = datetime(2026, 11, 23, hour, tzinfo=ZoneInfo(config.BUSINESS_TZ))
        delay, streak = next_poll_schedule(outcome, 6, rng=lambda: 1, now=now)
        assert delay == timedelta(hours=8)
        assert streak == 7

    @pytest.mark.parametrize("draw, hours", [(0.0, 6), (0.5, 7), (1.0, 8)])
    def test_business_hours_cap_is_randomized_between_six_and_eight_hours(self, draw, hours):
        from zoneinfo import ZoneInfo
        now = datetime(2026, 11, 23, 9, tzinfo=ZoneInfo(config.BUSINESS_TZ))
        draws = iter([0.5, draw])
        delay, _ = next_poll_schedule(Outcome.UNCHANGED_304, 6, rng=lambda: next(draws), now=now)
        assert delay == timedelta(hours=hours)

    def test_short_backoff_is_not_raised_to_the_cap(self):
        from zoneinfo import ZoneInfo
        now = datetime(2026, 11, 23, 9, tzinfo=ZoneInfo(config.BUSINESS_TZ))
        delay, _ = next_poll_schedule(Outcome.UNCHANGED_304, 0, rng=no_jitter, now=now)
        assert delay == timedelta(hours=4)

    @pytest.mark.parametrize("stamp, window", [
        ("2026-11-20T21:00:00-05:00", "2026-11-23T13:00:00+00:00"),
        ("2026-11-23T23:00:00-05:00", "2026-11-24T13:00:00+00:00"),
        ("2026-03-06T21:00:00-05:00", "2026-03-09T12:00:00+00:00"),
        ("2026-10-30T21:00:00-04:00", "2026-11-02T13:00:00+00:00"),
        ("2026-11-23T07:00:00-05:00", "2026-11-23T13:00:00+00:00"),
        ("2026-11-23T20:00:00-05:00", "2026-11-24T13:00:00+00:00"),
    ])
    def test_clamp_uses_next_business_window_and_dst(self, stamp, window):
        now = datetime.fromisoformat(stamp).astimezone(timezone.utc)
        delay, streak = next_poll_schedule(Outcome.UNCHANGED_304, 6, rng=no_jitter, now=now)
        half_spread = timedelta(seconds=config.BUSINESS_MORNING_SPREAD / 2)
        assert now + delay == datetime.fromisoformat(window) + half_spread
        assert streak == 7

    @pytest.mark.parametrize("offset, clamped", [(-1, False), (0, False), (1, True)])
    def test_morning_spread_endpoint(self, offset, clamped):
        from zoneinfo import ZoneInfo
        tz = ZoneInfo(config.BUSINESS_TZ)
        window = datetime(2026, 11, 23, config.BUSINESS_START_HOUR, tzinfo=tz)
        endpoint = window + timedelta(seconds=config.BUSINESS_MORNING_SPREAD)
        # Sunday evening: outside business hours, so only the morning clamp applies.
        now = endpoint - timedelta(hours=16) + timedelta(seconds=offset)
        delay, _ = next_poll_schedule(Outcome.UNCHANGED_304, 2, rng=no_jitter, now=now)
        expected = window + timedelta(seconds=config.BUSINESS_MORNING_SPREAD / 2) if clamped else now + timedelta(hours=16)
        assert now + delay == expected

    def test_morning_spread_uses_injected_rng(self):
        now = datetime(2026, 11, 24, 4, tzinfo=timezone.utc)
        for spread in (0, 0.25, 1):
            draws = iter([0.5, spread])
            delay, _ = next_poll_schedule(Outcome.UNCHANGED_FINGERPRINT, 6, rng=lambda: next(draws), now=now)
            assert now + delay == datetime(2026, 11, 24, 13, tzinfo=timezone.utc) + timedelta(seconds=config.BUSINESS_MORNING_SPREAD * spread)

    @pytest.mark.parametrize("outcome", [Outcome.OK, Outcome.FAILED, Outcome.INVALID])
    @pytest.mark.parametrize("stamp", ["2026-11-23T14:00:00+00:00", "2026-03-07T02:00:00+00:00"])
    def test_other_outcomes_are_untouched(self, outcome, stamp):
        assert next_poll_schedule(outcome, 6, 4, lambda: 0.8, datetime.fromisoformat(stamp)) == _poll_backoff(outcome, 6, 4, lambda: 0.8)

    def test_short_delay_before_next_window_is_preserved(self):
        now = datetime(2026, 11, 24, 2, tzinfo=timezone.utc)
        assert next_poll_schedule(Outcome.UNCHANGED_304, rng=no_jitter, now=now) == (timedelta(hours=4), 1)


class TestAshbyOneTimeInterval:
    def _job(self, interval):
        return {
            "id": "j1",
            "title": "Engineer",
            "descriptionPlain": "Build things.",
            "compensation": {
                "summaryComponents": [
                    {
                        "compensationType": "Salary",
                        "interval": interval,
                        "minValue": 5000,
                        "maxValue": 6000,
                    }
                ]
            },
        }

    @pytest.mark.parametrize("interval", ["1 time", "weird", None])
    def test_unmappable_interval_means_no_salary_not_a_dropped_job(self, interval):
        mapped = map_ashby_job(self._job(interval), "afterquery", "AfterQuery")
        assert mapped.ats_job_id == "j1"
        assert (mapped.salary_low, mapped.salary_high) == (None, None)

    def test_annual_interval_still_mapped(self):
        mapped = map_ashby_job(self._job("1 YEAR"), "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (5000, 6000)


TEST_DB_URL = os.getenv("TEST_DATABASE_URL")


@pytest.fixture(scope="module")
def engine():
    if not TEST_DB_URL:
        pytest.skip("TEST_DATABASE_URL not set")
    assert any(h in TEST_DB_URL for h in ("localhost", "127.0.0.1")), "scratch DB only"
    return create_engine(TEST_DB_URL)


@pytest.fixture
def make_session(engine):
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE ats_company RESTART IDENTITY CASCADE"))
    maker = sessionmaker(bind=engine, expire_on_commit=False)
    sessions = []

    def make():
        sessions.append(maker())
        return sessions[-1]

    yield make
    for s in sessions:
        s.close()


@pytest.fixture
def db(make_session):
    return make_session()


def _add(db, n, provider="greenhouse", due_hours_ago=1, **cols):
    for i in range(n):
        db.execute(
            text(
                """
                INSERT INTO ats_company
                    (provider, board_token, discovered_via, next_poll_at,
                     claimed_until, active, unchanged_streak)
                VALUES (:provider, :token, 'manual',
                    now() - make_interval(hours => :ago) + make_interval(secs => :i),
                    :claimed_until, :active, :streak)
                """
            ),
            {
                "provider": provider,
                "token": f"{provider}-{due_hours_ago}-{i}",
                "ago": due_hours_ago,
                "i": i,
                "claimed_until": cols.get("claimed_until"),
                "active": cols.get("active", True),
                "streak": cols.get("streak", 0),
            },
        )
    db.commit()


def _row(db, company_id):
    return db.execute(
        text("SELECT * FROM ats_company WHERE id = :id"), {"id": company_id}
    ).one()


def _hours_from_now(db, ts):
    return db.execute(
        text("SELECT extract(epoch FROM (CAST(:t AS timestamptz) - now())) / 3600"),
        {"t": ts},
    ).scalar()


class TestClaim:
    def test_concurrent_claimers_get_disjoint_complete_sets(self, db, make_session):
        _add(db, 200)
        claimed = [[], []]
        barrier = threading.Barrier(2)

        def worker(idx):
            session = make_session()
            barrier.wait()
            while batch := claim_companies(session, 7):
                claimed[idx].extend(c.id for c in batch)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        a, b = set(claimed[0]), set(claimed[1])
        assert not a & b
        assert len(a) + len(b) == 200 == len(claimed[0]) + len(claimed[1])

    def test_leased_boards_are_skipped_until_the_lease_expires(self, db):
        _add(db, 3)
        assert len(claim_companies(db, 10)) == 3
        assert claim_companies(db, 10) == []
        db.execute(
            text("UPDATE ats_company SET claimed_until = now() - interval '1 second'")
        )
        db.commit()
        assert len(claim_companies(db, 10)) == 3

    def test_only_due_active_boards_matching_filters_are_claimed(self, db):
        _add(db, 2, "greenhouse")
        _add(db, 2, "lever")
        _add(db, 2, "ashby", due_hours_ago=-5)
        _add(db, 2, "ashby", active=False)
        assert {c.provider for c in claim_companies(db, 10, provider="lever")} == {
            "lever"
        }
        assert {c.provider for c in claim_companies(db, 10)} == {"greenhouse"}

    def test_claims_most_overdue_first_and_release_requeues(self, db):
        _add(db, 2, due_hours_ago=1)
        _add(db, 2, due_hours_ago=9)
        first = claim_companies(db, 2)
        assert {c.board_token for c in first} == {"greenhouse-9-0", "greenhouse-9-1"}
        release_companies(db, first)
        assert len(claim_companies(db, 10)) == 4

    def test_state_is_carried_on_the_claim(self, db):
        _add(db, 1, streak=3)
        (company,) = claim_companies(db, 1)
        assert company.unchanged_streak == 3 and company.consecutive_failures == 0


def _result(company, outcome):
    return BoardFetchResult(
        company.provider,
        company.board_token,
        outcome=outcome,
        fetched=1,
        fingerprint="fp",
    )


class TestPollDueBoards:
    def _patch_fetch(self, outcome=Outcome.UNCHANGED_FINGERPRINT, on_call=None):
        def fake(company):
            if on_call:
                on_call()
            return _result(company, outcome)

        return mock.patch.object(ats_boards, "fetch_and_map_board", side_effect=fake)

    def test_drains_queue_and_reschedules_boards(self, db):
        _add(db, 25)
        with self._patch_fetch():
            summary = poll_due_boards(
                db, concurrency=2, budget_seconds=60, claim_batch=10
            )
        assert summary["stop_reason"] == "queue_empty"
        assert summary["claimed"] == summary["processed"] == 25
        assert (summary["backlog_start"], summary["backlog_end"]) == (25, 0)
        assert summary["overdue_6h_start"] == 0
        rows = db.execute(text("SELECT * FROM ats_company")).all()
        assert all(r.claimed_until is None and r.unchanged_streak == 1 for r in rows)
        # A poll near the morning deadline may be scheduled sooner than four hours.
        assert all(0 <= _hours_from_now(db, r.next_poll_at) <= 4.5 for r in rows)

    def test_deadline_stops_claiming_and_releases_unstarted_boards(self, db):
        _add(db, 60, due_hours_ago=7)
        ticks = {"now": 0.0}

        def advance():
            ticks["now"] += 1

        with self._patch_fetch(on_call=advance):
            summary = poll_due_boards(
                db,
                concurrency=1,
                budget_seconds=10,
                claim_batch=20,
                clock=lambda: ticks["now"],
            )
        assert summary["stop_reason"] == "deadline"
        assert summary["processed"] < 60
        assert summary["processed"] + summary["released"] == summary["claimed"]
        assert summary["overdue_6h_start"] == 60 and summary["overdue_6h_end"] > 0
        assert (
            db.execute(
                text("SELECT count(*) FROM ats_company WHERE claimed_until IS NOT NULL")
            ).scalar()
            == 0
        )
        assert backlog_counts(db)[0] == 60 - summary["processed"]

    def test_limit_and_provider_filters_apply_to_the_claim(self, db):
        _add(db, 10, "greenhouse")
        _add(db, 10, "lever")
        with self._patch_fetch():
            summary = poll_due_boards(
                db,
                concurrency=2,
                budget_seconds=60,
                claim_batch=4,
                provider="lever",
                limit=6,
            )
        assert summary["claimed"] == summary["processed"] == 6
        assert summary["stop_reason"] == "limit"
        assert (
            db.execute(
                text(
                    "SELECT count(*) FROM ats_company "
                    "WHERE provider = 'greenhouse' AND last_polled_at IS NOT NULL"
                )
            ).scalar()
            == 0
        )


class TestScheduleWrites:
    def test_unchanged_batch_sets_per_row_schedule_and_streak(self, db):
        _add(db, 3)
        batch = UnchangedBatch()
        batch.add(db, 1, timedelta(hours=4), 1)
        batch.add(db, 2, timedelta(hours=16), 3)
        batch.add(db, 3, timedelta(hours=72), 6)
        batch.flush(db)
        got = {
            i: (
                round(_hours_from_now(db, _row(db, i).next_poll_at), 1),
                _row(db, i).unchanged_streak,
            )
            for i in (1, 2, 3)
        }
        assert got == {1: (4.0, 1), 2: (16.0, 3), 3: (72.0, 6)}
        assert _row(db, 1).claimed_until is None

    def _process(self, db, outcome, streak=0, **company_kwargs):
        _add(db, 1, streak=streak)
        (company,) = claim_companies(db, 1)
        company = Company(**{**company.__dict__, **company_kwargs})
        process_company(db, company, _result(company, outcome), UnchangedBatch())
        db.commit()
        return _row(db, company.id)

    def test_invalid_board_is_weekly_and_counts_a_failure(self, db):
        row = self._process(db, Outcome.INVALID)
        assert 151 <= _hours_from_now(db, row.next_poll_at) <= 185
        assert row.consecutive_failures == 1 and row.claimed_until is None

    def test_transient_failure_retries_in_about_an_hour(self, db):
        row = self._process(db, Outcome.FAILED)
        assert 0.85 <= _hours_from_now(db, row.next_poll_at) <= 1.15
        assert row.active

    def test_failure_backoff_uses_consecutive_failures(self, db):
        row = self._process(db, Outcome.FAILED, consecutive_failures=3)
        assert 7 <= _hours_from_now(db, row.next_poll_at) <= 9

    def test_changed_board_resets_streak_and_polls_in_two_hours(self, db):
        with mock.patch.object(
            ats_boards, "upsert_board_jobs", return_value=(0, 0)
        ), mock.patch.object(ats_boards, "close_vanished_jobs", return_value=0):
            row = self._process(db, Outcome.OK, streak=5, unchanged_streak=5)
        assert row.unchanged_streak == 0
        assert 1.7 <= _hours_from_now(db, row.next_poll_at) <= 2.3


class TestDiscovery:
    def test_rediscovery_keeps_schedule_and_new_boards_are_due_now(self, db):
        _add(db, 1, "ashby", due_hours_ago=-30, streak=4)
        before = _row(db, 1)
        refs = [AtsJobRef("ashby", before.board_token), AtsJobRef("lever", "brandnew")]
        upsert_ats_companies(db, refs, "serp", {})
        after = _row(db, 1)
        assert (after.next_poll_at, after.unchanged_streak) == (before.next_poll_at, 4)
        new = db.execute(
            text("SELECT * FROM ats_company WHERE board_token = 'brandnew'")
        ).one()
        assert _hours_from_now(db, new.next_poll_at) <= 0.01
        assert (new.unchanged_streak, new.claimed_until) == (0, None)
        assert [c.board_token for c in claim_companies(db, 5)] == ["brandnew"]
