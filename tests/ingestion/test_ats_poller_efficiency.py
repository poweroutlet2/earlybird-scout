import json
from pathlib import Path
from unittest import mock

import pytest

from earlybird_scout.ingestion import ats_boards
from earlybird_scout.ingestion.ats_boards import (
    PROVIDERS,
    BoardFetchResult,
    Company,
    Outcome,
    PollState,
    RunStats,
    UnchangedBatch,
    _interleave_by_provider,
    compute_fingerprint,
    fetch_and_map_board,
    fetch_board_jobs,
    process_company,
)

FIXTURES = Path(__file__).parent / "fixtures"


def _load(name):
    return json.loads((FIXTURES / name).read_text())


class TestFingerprint:
    def test_stable_regardless_of_job_order(self):
        jobs = _load("greenhouse_board.json")["jobs"]
        assert compute_fingerprint("greenhouse", jobs) == compute_fingerprint(
            "greenhouse", list(reversed(jobs))
        )

    def test_greenhouse_changes_when_updated_at_changes(self):
        jobs = _load("greenhouse_board.json")["jobs"]
        before = compute_fingerprint("greenhouse", jobs)
        edited = [dict(jobs[0], updated_at="2099-01-01T00:00:00-05:00"), *jobs[1:]]
        assert compute_fingerprint("greenhouse", edited) != before

    def test_greenhouse_ignores_content_without_timestamp_change(self):
        jobs = _load("greenhouse_board.json")["jobs"]
        edited = [dict(jobs[0], content="different"), *jobs[1:]]
        assert compute_fingerprint("greenhouse", edited) == compute_fingerprint(
            "greenhouse", jobs
        )

    def test_greenhouse_changes_when_job_added_or_removed(self):
        jobs = _load("greenhouse_board.json")["jobs"]
        base = compute_fingerprint("greenhouse", jobs)
        assert compute_fingerprint("greenhouse", jobs[1:]) != base
        extra = {"id": 999, "updated_at": jobs[0]["updated_at"]}
        assert compute_fingerprint("greenhouse", [*jobs, extra]) != base

    @pytest.mark.parametrize(
        "provider,fixture", [("lever", "lever_board.json"), ("ashby", "ashby_board.json")]
    )
    def test_lever_and_ashby_detect_any_edit(self, provider, fixture):
        payload = _load(fixture)
        jobs = payload if isinstance(payload, list) else payload["jobs"]
        before = compute_fingerprint(provider, jobs)
        assert compute_fingerprint(provider, list(jobs)) == before
        edited = [dict(jobs[0], extra_field="x"), *jobs[1:]]
        assert compute_fingerprint(provider, edited) != before


class TestProviderTable:
    def test_every_provider_has_mapper_and_fingerprint(self):
        assert set(PROVIDERS) == {"greenhouse", "lever", "ashby"}
        for config in PROVIDERS.values():
            assert "{token}" in config.url and callable(config.mapper)
            assert callable(config.fingerprint)

    def test_only_greenhouse_has_a_list_url(self):
        assert PROVIDERS["greenhouse"].list_url
        assert PROVIDERS["lever"].list_url is None
        assert PROVIDERS["ashby"].list_url is None

    def test_only_lever_has_invalid_payload_hook(self):
        assert PROVIDERS["lever"].is_invalid_payload({"ok": False})
        assert not PROVIDERS["lever"].is_invalid_payload([])
        assert PROVIDERS["greenhouse"].is_invalid_payload is None


class TestUnchangedDetection:
    def test_304_marks_unchanged_without_a_body(self, board_server):
        board_server.point("lever", url="/acme")
        board_server.script("/acme", (304, None, {}))
        result = fetch_board_jobs("lever", "acme", PollState("fp", '"etag"'))
        assert result.outcome is Outcome.UNCHANGED_304 and result.unchanged
        assert result.fingerprint == "fp" and result.etag == '"etag"'
        assert board_server.requests[0][1]["If-None-Match"] == '"etag"'
        assert result.bytes_downloaded == 0

    def test_etag_not_sent_without_stored_fingerprint(self, board_server):
        board_server.point("lever", url="/acme")
        board_server.script("/acme", (200, [], {}))
        fetch_board_jobs("lever", "acme", PollState(None, '"etag"'))
        assert "If-None-Match" not in board_server.requests[0][1]

    def test_matching_fingerprint_skips_greenhouse_content_fetch(self, board_server):
        jobs = _load("greenhouse_board.json")["jobs"]
        board_server.point("greenhouse", url="/full/stripe", list_url="/list/stripe")
        board_server.script("/list/stripe", (200, {"jobs": jobs}, {"ETag": 'W/"new"'}))
        state = PollState(compute_fingerprint("greenhouse", jobs), 'W/"old"')
        result = fetch_board_jobs("greenhouse", "stripe", state)
        assert result.outcome is Outcome.UNCHANGED_FINGERPRINT and result.jobs == []
        assert board_server.paths() == ["/list/stripe"]
        assert result.etag == 'W/"new"'

    def test_changed_greenhouse_board_fetches_content_second(self, board_server):
        jobs = _load("greenhouse_board.json")["jobs"]
        board_server.point("greenhouse", url="/full/stripe", list_url="/list/stripe")
        board_server.script("/list/stripe", (200, {"jobs": jobs}, {"ETag": "list"}))
        board_server.script("/full/stripe", (200, {"jobs": jobs}, {"ETag": "full"}))
        result = fetch_board_jobs("greenhouse", "stripe", PollState("stale-fp", None))
        assert result.outcome is Outcome.OK and result.jobs == jobs
        assert result.etag == "list"
        assert board_server.paths() == ["/list/stripe", "/full/stripe"]

    def test_first_poll_skips_list_and_stores_no_etag(self, board_server):
        jobs = _load("greenhouse_board.json")["jobs"]
        board_server.point("greenhouse", url="/full/stripe", list_url="/list/stripe")
        board_server.script("/full/stripe", (200, {"jobs": jobs}, {"ETag": "full"}))
        result = fetch_board_jobs("greenhouse", "stripe")
        assert board_server.paths() == ["/full/stripe"]
        assert result.outcome is Outcome.OK and result.etag is None
        assert result.fingerprint == compute_fingerprint("greenhouse", jobs)

    def test_single_url_provider_stores_its_etag(self, board_server):
        board_server.point("ashby", url="/acme")
        board_server.script("/acme", (200, {"jobs": []}, {"ETag": "e"}))
        assert fetch_board_jobs("ashby", "acme").etag == "e"

    def test_unchanged_board_is_not_mapped(self):
        unchanged = BoardFetchResult("lever", "acme", outcome=Outcome.UNCHANGED_304)
        with mock.patch.object(ats_boards, "fetch_board_jobs", return_value=unchanged):
            result = fetch_and_map_board(Company(1, "lever", "acme", None, PollState("fp", "e")))
        assert result.mapped == [] and "map" not in result.timings


class TestOutcome:
    @pytest.mark.parametrize(
        "outcome,ok,unchanged",
        [
            (Outcome.OK, True, False),
            (Outcome.UNCHANGED_304, True, True),
            (Outcome.UNCHANGED_FINGERPRINT, True, True),
            (Outcome.INVALID, False, False),
            (Outcome.FAILED, False, False),
        ],
    )
    def test_derived_properties(self, outcome, ok, unchanged):
        result = BoardFetchResult("ashby", "a", outcome=outcome)
        assert (result.ok, result.unchanged) == (ok, unchanged)


class TestSkipPath:
    COMPANY = Company(7, "ashby", "acme", "Acme", PollState("fp", "etag"))

    def _unchanged(self, etag="etag", outcome=Outcome.UNCHANGED_304):
        return BoardFetchResult(
            "ashby", "acme", outcome=outcome, fetched=5, fingerprint="fp", etag=etag
        )

    def test_unchanged_boards_are_batched_into_one_update(self):
        session = mock.Mock()
        batch = UnchangedBatch(size=3)
        with mock.patch.object(ats_boards, "upsert_board_jobs") as upsert, \
             mock.patch.object(ats_boards, "close_vanished_jobs") as close:
            for company_id in (1, 2):
                company = Company(company_id, "ashby", "acme", "Acme", PollState("fp", "etag"))
                counts = process_company(session, company, self._unchanged(), batch)
            session.execute.assert_not_called()
            process_company(
                session, Company(3, "ashby", "acme", "Acme", PollState("fp", "etag")),
                self._unchanged(), batch,
            )
        upsert.assert_not_called()
        close.assert_not_called()
        assert session.execute.call_count == 1
        sql = str(session.execute.call_args.args[0])
        assert "unnest" in sql and "job_posting" not in sql
        assert session.execute.call_args.args[1]["ids"] == [1, 2, 3]
        assert session.execute.call_args.args[1]["streaks"] == [1, 1, 1]
        assert session.commit.call_count == 1
        assert counts["upserted"] == 0 and counts["closed"] == 0

    def test_flush_writes_remainder_and_is_noop_when_empty(self):
        session = mock.Mock()
        batch = UnchangedBatch()
        batch.flush(session)
        session.execute.assert_not_called()
        process_company(session, self.COMPANY, self._unchanged(), batch)
        batch.flush(session)
        assert session.execute.call_args.args[1]["ids"] == [7]

    def test_changed_etag_is_written_individually(self):
        session = mock.Mock()
        batch = UnchangedBatch()
        result = self._unchanged("new-etag", Outcome.UNCHANGED_FINGERPRINT)
        process_company(session, self.COMPANY, result, batch)
        assert batch.rows == []
        sql = str(session.execute.call_args.args[0])
        assert "last_etag" in sql
        assert session.execute.call_args.args[1]["etag"] == "new-etag"

    def test_validators_stored_only_after_successful_upsert(self):
        result = BoardFetchResult(
            "ashby", "acme", outcome=Outcome.OK, fingerprint="new", etag="e"
        )
        session = mock.MagicMock()
        with mock.patch.object(ats_boards, "upsert_board_jobs", return_value=(1, 1)), \
             mock.patch.object(ats_boards, "close_vanished_jobs", return_value=0):
            process_company(session, self.COMPANY, result, UnchangedBatch())
        assert "last_fingerprint" in str(session.execute.call_args.args[0])

        session = mock.MagicMock()
        with mock.patch.object(
            ats_boards, "upsert_board_jobs", side_effect=RuntimeError("boom")
        ), mock.patch.object(ats_boards, "close_vanished_jobs", return_value=0):
            process_company(session, self.COMPANY, result, UnchangedBatch())
        assert "last_fingerprint" not in str(session.execute.call_args.args[0])

    def test_validators_not_rewritten_when_identical(self):
        result = BoardFetchResult(
            "ashby", "acme", outcome=Outcome.OK, fingerprint="fp", etag="etag"
        )
        session = mock.MagicMock()
        with mock.patch.object(ats_boards, "upsert_board_jobs", return_value=(1, 0)), \
             mock.patch.object(ats_boards, "close_vanished_jobs", return_value=0):
            process_company(session, self.COMPANY, result, UnchangedBatch())
        assert "last_fingerprint" not in str(session.execute.call_args.args[0])

    def test_failed_fetch_does_not_touch_fingerprint(self):
        session = mock.Mock()
        process_company(
            session, self.COMPANY, BoardFetchResult("ashby", "acme"), UnchangedBatch()
        )
        assert "last_fingerprint" not in str(session.execute.call_args.args[0])
        assert "consecutive_failures + 1" in str(session.execute.call_args.args[0])


class TestInterleave:
    def test_round_robin_by_provider(self):
        companies = [
            Company(i, provider, f"t{i}")
            for i, provider in enumerate(["greenhouse"] * 4 + ["lever"] * 2 + ["ashby"])
        ]
        order = [c.provider for c in _interleave_by_provider(companies)]
        assert order == ["greenhouse", "lever", "ashby", "greenhouse", "lever", "greenhouse", "greenhouse"]


class TestRunStats:
    def test_summary_buckets_and_slowest(self):
        stats = RunStats()
        zero = {"fetched": 0, "mapped": 0, "upserted": 0, "inserted": 0, "closed": 0}
        results = [
            BoardFetchResult("ashby", "a", outcome=Outcome.UNCHANGED_304, timings={"fetch": 1}),
            BoardFetchResult("ashby", "b", outcome=Outcome.OK, timings={"fetch": 9}, throttled=2),
            BoardFetchResult("lever", "c", outcome=Outcome.INVALID),
            BoardFetchResult("lever", "d"),
            BoardFetchResult("lever", "e", outcome=Outcome.UNCHANGED_FINGERPRINT),
        ]
        for result in results:
            stats.record(result, zero)
        summary = stats.summary(12.0, 12)
        assert (summary["unchanged"], summary["not_modified_304"], summary["changed"]) == (2, 1, 1)
        assert (summary["invalid_404"], summary["failed"]) == (1, 1)
        assert summary["throttled_boards"] == 1 and summary["throttled_429s"] == 2
        assert summary["slowest_fetch"][0] == {"board": "ashby/b", "seconds": 9.0}
        json.dumps(summary)

    def test_slowest_is_bounded(self):
        stats = RunStats()
        zero = dict.fromkeys(("fetched", "mapped", "upserted", "inserted", "closed"), 0)
        for i in range(20):
            stats.record(
                BoardFetchResult("ashby", str(i), outcome=Outcome.OK, timings={"fetch": i}), zero
            )
        top = stats.summary(1, 1)["slowest_fetch"]
        assert [t["board"] for t in top] == [f"ashby/{i}" for i in range(19, 14, -1)]
