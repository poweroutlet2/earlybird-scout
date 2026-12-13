import json
from datetime import datetime
from pathlib import Path
from unittest import mock

from earlybird_scout.ingestion import ats_boards
from earlybird_scout.ingestion.ats_boards import (
    Outcome,
    fetch_board_jobs,
    map_ashby_job,
    map_greenhouse_job,
    map_lever_job,
)

FIXTURES = Path(__file__).parent / "fixtures"


def _load(name):
    return json.loads((FIXTURES / name).read_text())


class TestMapGreenhouseJob:
    def test_maps_job_fields(self):
        job = _load("greenhouse_board.json")["jobs"][0]
        mapped = map_greenhouse_job(job, "stripe", "Stripe Inc")

        assert mapped.ats_provider == "greenhouse"
        assert mapped.ats_board_token == "stripe"
        assert mapped.ats_job_id == "8172508"
        assert mapped.title == "Abuse Investigator"
        assert mapped.company_name == "Stripe"
        assert mapped.location == "Dublin"
        assert "abuse" in mapped.description
        assert mapped.date_posted == datetime(2026, 9, 3, 17, 32, 53)
        assert (
            mapped.application_url
            == "https://boards.greenhouse.io/stripe/jobs/8172508"
        )
        assert mapped.application_provider == "greenhouse"
        assert mapped.is_remote is False

    def test_remote_detection_and_fallback_date(self):
        job = _load("greenhouse_board.json")["jobs"][1]
        mapped = map_greenhouse_job(job, "acme", None)

        assert mapped.is_remote is True
        assert mapped.company_name == "Acme"
        assert mapped.date_posted == datetime(2026, 9, 10, 9, 0, 0)


class TestMapLeverJob:
    def test_maps_job_fields(self):
        job = _load("lever_board.json")[0]
        mapped = map_lever_job(job, "palantir", "Palantir")

        assert mapped.ats_provider == "lever"
        assert mapped.ats_job_id == "6ed76ce8-4156-4b60-b120-403538bd66cd"
        assert mapped.title == "Administrative Business Partner"
        assert mapped.location == "Singapore, Singapore"
        assert mapped.company_name == "Palantir"
        assert mapped.date_posted == datetime(2026, 8, 11, 17, 38, 11, 368000)
        assert mapped.salary_low is None and mapped.salary_high is None
        assert (
            mapped.application_url
            == "https://jobs.lever.co/palantir/6ed76ce8-4156-4b60-b120-403538bd66cd"
        )
        assert mapped.application_provider == "lever"

    def test_hourly_salary_annualized_and_html_description(self):
        job = _load("lever_board.json")[1]
        mapped = map_lever_job(job, "palantir", None)

        assert mapped.salary_low == 60 * 2080
        assert mapped.salary_high == 80 * 2080
        assert mapped.description == "Own infrastructure."
        assert mapped.is_remote is True


class TestMapAshbyJob:
    def test_maps_job_fields_with_yearly_salary(self):
        job = _load("ashby_board.json")["jobs"][0]
        mapped = map_ashby_job(job, "openai", "OpenAI")

        assert mapped.ats_provider == "ashby"
        assert mapped.ats_job_id == "8fb1615c-34bf-47c4-a1d1-b7b2f836bbd3"
        assert mapped.title == "Technical Program Manager"
        assert mapped.location == "San Francisco"
        assert mapped.salary_low == 257000
        assert mapped.salary_high == 335000
        assert mapped.date_posted == datetime(2026, 3, 12, 16, 38, 15, 322000)
        assert (
            mapped.application_url
            == "https://jobs.ashbyhq.com/openai/8fb1615c-34bf-47c4-a1d1-b7b2f836bbd3"
        )
        assert mapped.application_provider == "ashby"

    def test_hourly_salary_annualized_and_is_remote_flag(self):
        job = _load("ashby_board.json")["jobs"][1]
        mapped = map_ashby_job(job, "openai", None)

        assert mapped.salary_low == 50 * 2080
        assert mapped.salary_high == 70 * 2080
        assert mapped.is_remote is True
        assert mapped.description == "Help customers."


class TestMapRemoteDetection:
    """Mappers must feed structured workplace info into detect_is_remote."""

    def test_greenhouse_remote_location(self):
        job = {
            "id": "123",
            "title": "Engineer",
            "location": {"name": "Remote - US"},
            "content": "<p>Build things.</p>",
        }
        assert map_greenhouse_job(job, "acme", None).is_remote is True

    def test_greenhouse_incidental_description_remote_is_not_remote(self):
        job = {
            "id": "123",
            "title": "Engineer",
            "location": {"name": "Dublin"},
            "content": "<p>Work with remote teams.</p>",
        }
        assert map_greenhouse_job(job, "acme", None).is_remote is False

    def test_greenhouse_negated_description_is_not_remote(self):
        job = {
            "id": "123",
            "title": "Engineer",
            "location": {"name": "Austin, TX"},
            "content": "<p>This is not a remote position.</p>",
        }
        assert map_greenhouse_job(job, "acme", None).is_remote is False

    def test_lever_workplace_type_wins_over_description(self):
        job = {
            "id": "abc",
            "text": "Engineer",
            "categories": {"location": "Austin, TX"},
            "workplaceType": "hybrid",
            "descriptionPlain": "This is a fully remote position.",
        }
        assert map_lever_job(job, "acme", None).is_remote is False

    def test_lever_remote_workplace_type(self):
        job = {
            "id": "abc",
            "text": "Engineer",
            "categories": {"location": "Austin, TX"},
            "workplaceType": "remote",
            "descriptionPlain": "Work from the office downtown.",
        }
        assert map_lever_job(job, "acme", None).is_remote is True

    def test_lever_on_site_workplace_type(self):
        job = {
            "id": "abc",
            "text": "Engineer",
            "categories": {"location": "Austin, TX"},
            "workplaceType": "on-site",
        }
        assert map_lever_job(job, "acme", None).is_remote is False

    def test_ashby_structured_is_remote_false_wins_over_text(self):
        job = {
            "id": "abc",
            "title": "Remote Engineer",
            "location": "Austin",
            "workplaceType": "Hybrid",
            "isRemote": False,
            "descriptionPlain": "This is a fully remote position.",
        }
        assert map_ashby_job(job, "acme", None).is_remote is False

    def test_ashby_is_remote_true_but_hybrid_workplace_is_not_remote(self):
        job = {
            "id": "abc",
            "title": "Data Engineer",
            "location": "San Francisco",
            "workplaceType": "Hybrid",
            "isRemote": True,
            "descriptionPlain": "Come build with us.",
        }
        assert map_ashby_job(job, "acme", None).is_remote is False

    def test_ashby_is_remote_true_but_hybrid_location_is_not_remote(self):
        job = {
            "id": "abc",
            "title": "Engineer",
            "location": "San Francisco / Hybrid",
            "isRemote": True,
        }
        assert map_ashby_job(job, "acme", None).is_remote is False

    def test_ashby_onsite_workplace_overrides_is_remote(self):
        job = {"id": "abc", "title": "E", "location": "NYC", "workplaceType": "OnSite", "isRemote": True}
        assert map_ashby_job(job, "acme", None).is_remote is False

    def test_greenhouse_hybrid_location_with_remote_description_not_remote(self):
        job = {
            "id": 1,
            "title": "Engineer",
            "location": {"name": "Hybrid - New York"},
            "content": "Some teammates work remotely and this role is fully remote friendly.",
            "updated_at": "2024-01-01T00:00:00Z",
        }
        assert map_greenhouse_job(job, "acme", None).is_remote is False

    def test_ashby_remote_workplace_type_without_flag(self):
        job = {
            "id": "abc",
            "title": "Engineer",
            "location": "Austin",
            "workplaceType": "Remote",
            "descriptionPlain": "Come build with us.",
        }
        assert map_ashby_job(job, "acme", None).is_remote is True


class TestSalaryFromDescription:
    """Board APIs rarely return compensation; descriptions fill the gap."""

    def test_greenhouse_salary_extracted_from_description(self):
        job = {
            "id": "9",
            "title": "Engineer",
            "location": {"name": "Austin, TX"},
            "content": "<p>Pay range: $120,000 - $150,000 per year.</p>",
        }
        mapped = map_greenhouse_job(job, "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (120000, 150000)

    def test_greenhouse_non_usd_ignored(self):
        job = {
            "id": "9",
            "title": "Engineer",
            "location": {"name": "London"},
            "content": "<p>Salary: £50,000 - £70,000.</p>",
        }
        mapped = map_greenhouse_job(job, "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (None, None)

    def test_greenhouse_hourly_annualized(self):
        job = {
            "id": "9",
            "title": "Technician",
            "location": {"name": "Remote"},
            "content": "<p>We pay $45 - $60 per hour.</p>",
        }
        mapped = map_greenhouse_job(job, "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (45 * 2080, 60 * 2080)

    def test_lever_falls_back_to_description(self):
        job = {
            "id": "abc",
            "text": "Engineer",
            "categories": {"location": "New York"},
            "descriptionPlain": "Salary: $80k - $100k.",
        }
        mapped = map_lever_job(job, "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (80000, 100000)

    def test_lever_structured_salary_beats_description(self):
        job = {
            "id": "abc",
            "text": "Engineer",
            "categories": {"location": "New York"},
            "descriptionPlain": "Salary: $80k - $100k.",
            "salaryRange": {
                "minRate": 60,
                "maxRate": 80,
                "rateInterval": "hourly",
                "currency": "USD",
            },
        }
        mapped = map_lever_job(job, "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (60 * 2080, 80 * 2080)

    def test_ashby_falls_back_to_description(self):
        job = {
            "id": "abc",
            "title": "Engineer",
            "location": "Austin",
            "descriptionPlain": "Compensation is $150,000 to $180,000 USD.",
        }
        mapped = map_ashby_job(job, "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (150000, 180000)

    def test_ashby_structured_salary_beats_description(self):
        job = {
            "id": "abc",
            "title": "Engineer",
            "location": "Austin",
            "descriptionPlain": "Compensation is $150,000 to $180,000 USD.",
            "compensation": {
                "summaryComponents": [
                    {
                        "compensationType": "Salary",
                        "minValue": 100,
                        "maxValue": 200,
                        "interval": "1 YEAR",
                    }
                ]
            },
        }
        mapped = map_ashby_job(job, "acme", None)
        assert (mapped.salary_low, mapped.salary_high) == (100, 200)


class TestBatchedPersistence:
    def _job(self, job_id, url=None):
        return ats_boards.MappedJob(
            ats_provider="greenhouse",
            ats_board_token="acme",
            ats_job_id=job_id,
            title="Engineer",
            application_url=url or f"https://boards.greenhouse.io/acme/jobs/{job_id}",
            application_provider="greenhouse",
            is_remote=True,
            date_posted=datetime(2026, 10, 1),
        )

    def test_dedupe_drops_repeated_ids_and_urls(self):
        jobs = [
            self._job("1"),
            self._job("1"),
            self._job("2", url="https://boards.greenhouse.io/acme/jobs/1"),
            self._job("3"),
        ]
        assert [j.ats_job_id for j in ats_boards._dedupe_jobs(jobs)] == ["1", "3"]

    def test_upsert_runs_adoption_then_one_batched_statement(self):
        session = mock.Mock()
        session.execute.return_value.all.return_value = []
        session.execute.return_value.fetchall.return_value = [(True,), (False,)]
        count = ats_boards.upsert_board_jobs(
            session, "greenhouse", "acme", [self._job("1"), self._job("2")]
        )
        assert count == (2, 1)
        statements = [c.args[0] for c in session.execute.call_args_list]
        assert statements == [
            ats_boards._STORED_HASHES_SQL,
            ats_boards._ADOPT_LEGACY_SQL,
            ats_boards._UPSERT_JOBS_SQL,
        ]
        assert session.execute.call_args_list[2].args[1]["ats_job_ids"] == ["1", "2"]

    def test_close_vanished_passes_seen_ids(self):
        session = mock.Mock()
        session.execute.return_value.rowcount = 3
        closed = ats_boards.close_vanished_jobs(
            session, "greenhouse", "acme", {"2", "1"}, datetime(2026, 1, 1)
        )
        assert closed == 3
        assert session.execute.call_args.args[1]["seen"] == ["1", "2"]


class TestMatcherIntegration:
    """The poller's output must line up with what the matcher keys on."""

    def _mapped_jobs(self):
        return [
            map_greenhouse_job(_load("greenhouse_board.json")["jobs"][0], "stripe", None),
            map_lever_job(_load("lever_board.json")[0], "palantir", None),
            map_ashby_job(_load("ashby_board.json")["jobs"][0], "openai", None),
        ]

    def test_application_providers_within_matcher_allowlist(self):
        from earlybird_scout.matcher.config import MATCHER_APPLICATION_PROVIDERS

        assert {job.application_provider for job in self._mapped_jobs()} <= set(
            MATCHER_APPLICATION_PROVIDERS
        )

    def test_matcher_remote_and_us_logic_honor_poller_fields(self):
        from earlybird_scout.matcher.filters import _is_remote, _is_us_based

        dublin = map_greenhouse_job(
            _load("greenhouse_board.json")["jobs"][0], "stripe", None
        )
        assert _is_remote(
            {"is_remote": dublin.is_remote, "location": dublin.location}
        ) is False

        remote = map_lever_job(_load("lever_board.json")[1], "palantir", None)
        assert _is_remote(
            {"is_remote": remote.is_remote, "location": remote.location}
        ) is True
        assert (
            _is_us_based(
                {"location": remote.location, "description": remote.description}
            )
            is True
        )

        singapore = map_lever_job(_load("lever_board.json")[0], "palantir", None)
        assert (
            _is_us_based(
                {"location": singapore.location, "description": singapore.description}
            )
            is False
        )


class TestFetchBoardJobs:
    def test_success_parses_jobs_list(self, board_server):
        board_server.point("greenhouse", url="/stripe")
        board_server.script("/stripe", (200, {"jobs": [{"id": 1}]}, {}))
        result = fetch_board_jobs("greenhouse", "stripe")
        assert result.outcome is Outcome.OK and result.ok
        assert result.jobs == [{"id": 1}]
        assert result.bytes_downloaded > 0

    def test_404_marks_invalid_token_without_retry(self, board_server):
        board_server.point("greenhouse", url="/goneboard")
        result = fetch_board_jobs("greenhouse", "goneboard")
        assert result.outcome is Outcome.INVALID and not result.ok
        assert len(board_server.requests) == 1
        assert result.bytes_downloaded == 0

    def test_lever_ok_false_body_marks_invalid_token(self, board_server):
        board_server.point("lever", url="/ghostco")
        board_server.script("/ghostco", (200, {"ok": False, "error": "nope"}, {}))
        assert fetch_board_jobs("lever", "ghostco").outcome is Outcome.INVALID

    def test_502_retries_then_succeeds(self, board_server):
        board_server.point("ashby", url="/openai")
        board_server.script("/openai", (502, None, {}), (200, {"jobs": []}, {}))
        result = fetch_board_jobs("ashby", "openai")
        assert result.outcome is Outcome.OK
        assert len(board_server.requests) == 2

    def test_exhausted_retries_fail(self, board_server):
        board_server.point("greenhouse", url="/stripe")
        board_server.script("/stripe", (503, None, {}))
        result = fetch_board_jobs("greenhouse", "stripe")
        assert result.outcome is Outcome.FAILED
        assert len(board_server.requests) == ats_boards.ATS_BOARD_FETCH_RETRIES + 1

    def test_connection_error_fails(self, board_server):
        board_server.point("lever", url="/palantir")
        board_server.close()
        assert fetch_board_jobs("lever", "palantir").outcome is Outcome.FAILED

    def test_429_honours_retry_after_and_counts_throttles(self, board_server):
        board_server.point("ashby", url="/acme")
        board_server.script(
            "/acme", (429, None, {"Retry-After": "7"}), (200, {"jobs": []}, {})
        )
        result = fetch_board_jobs("ashby", "acme")
        assert result.outcome is Outcome.OK and result.throttled == 1
        assert board_server.sleeps == [7.0]

    def test_retry_after_is_capped(self, board_server):
        board_server.point("ashby", url="/acme")
        board_server.script(
            "/acme", (429, None, {"Retry-After": "9999"}), (200, {"jobs": []}, {})
        )
        fetch_board_jobs("ashby", "acme")
        assert board_server.sleeps == [float(ats_boards.ATS_BOARD_MAX_RETRY_AFTER_SECONDS)]

    def test_persistent_429_gives_up(self, board_server):
        board_server.point("lever", url="/acme")
        board_server.script("/acme", (429, None, {}))
        result = fetch_board_jobs("lever", "acme")
        assert result.outcome is Outcome.FAILED
        assert result.throttled == ats_boards.ATS_BOARD_FETCH_RETRIES + 1
