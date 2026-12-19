import os
from datetime import datetime
from unittest import mock

import numpy as np
import pytest
from sqlalchemy import create_engine, text

from earlybird_scout.matcher import filters, locations, v2
from earlybird_scout.matcher.adapters import EarlybirdScoutAdapter
from earlybird_scout.matcher.match_strength import match_tier
from earlybird_scout.matcher.types import MatchResult

TEST_DB_URL = os.getenv("TEST_DATABASE_URL")


class _StubIndex:
    def __init__(self, ids, matrix):
        self.ids = np.asarray(ids, dtype=np.int64)
        self.matrix = np.asarray(matrix, dtype=np.float32)

    def search(self, vec, threshold=0.48, top_k=50):
        sims = self.matrix @ vec
        order = np.argsort(-sims)[:top_k]
        return [(int(self.ids[i]), float(sims[i])) for i in order if float(sims[i]) >= threshold]


def test_title_and_level_filters():
    search = {
        "search_id": 1,
        "owner_id": 1,
        "job_title": "software engineer",
        "exclude": ["Staff", "Intern"],
        "level": ["mid level", "senior level"],
        "remote_ok": True,
        "metros": [],
    }
    good = {
        "id": 1,
        "title": "Senior Backend Engineer",
        "description": "Python and Spark",
        "location": "Remote, United States",
        "job_level": None,
        "is_remote": True,
        "application_url": "https://boards.greenhouse.io/acme/jobs/1",
        "company_name": "Acme",
        "application_provider": "greenhouse",
        "source": "ats_board",
        "ats_board_token": "acme",
    }
    excluded = {**good, "id": 2, "title": "Staff Software Engineer"}
    assert filters.job_matches_search(good, search) is True
    assert filters.job_matches_search(excluded, search) is False


def test_location_metro_matching():
    assert "bay_area" in locations.location_metros("San Francisco, CA")
    assert "nyc" in locations.location_metros("New York, NY")
    assert "bay_area" not in locations.location_metros("Austin, TX")


def test_match_tier_thresholds():
    assert (
        match_tier(
            {"yes": 0.9},
            0.9,
            "Senior Software Engineer",
            "senior level",
            "software engineer",
        )
        <= 2
    )


@pytest.mark.skipif(not TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_earlybird_scout_adapter_write_dedup_and_run_once():
    engine = create_engine(TEST_DB_URL)
    with engine.begin() as conn:
        conn.execute(
            text(
                "TRUNCATE job_match, match_run, search_embedding, job_posting_embedding, "
                "search_profile, job_posting, ats_company, jev_pair_score, ai_usage RESTART IDENTITY CASCADE"
            )
        )
        profile_id = conn.execute(
            text(
                """
                INSERT INTO search_profile (name, job_title, resume_text, level, remote_ok, needs_backfill)
                VALUES ('Core SWE', 'Software Engineer', 'Senior Python and Spark engineer', 'senior level', true, true)
                RETURNING id
                """
            )
        ).scalar_one()
        posting_id = conn.execute(
            text(
                """
                INSERT INTO job_posting (
                    application_url, source, title, location, is_remote, date_posted,
                    application_provider, company_name, description, ats_provider, ats_board_token, ats_job_id
                )
                VALUES (
                    'https://boards.greenhouse.io/acme/jobs/99', 'ats_board',
                    'Senior Software Engineer', 'Remote (United States)', true, :dt,
                    'greenhouse', 'Acme', 'Build Spark and Python data pipelines',
                    'greenhouse', 'acme', '99'
                )
                RETURNING id
                """
            ),
            {"dt": datetime(2026, 12, 1)},
        ).scalar_one()

    adapter = EarlybirdScoutAdapter()
    vec = np.ones(4, dtype=np.float32)
    vec /= np.linalg.norm(vec)
    vec_f16 = vec.astype("<f2")

    class _FakeClient:
        spent = 0.0

        def embed(self, texts, purpose, context=None):
            return np.tile(vec_f16, (len(texts), 1))

        def score(self, candidate, job):
            return 0.88, {"probabilities": {"field": 0.92, "requirements": 0.96}}

        def score_role(self, candidate, job):
            return 0.95, {"probabilities": {"role": 0.95}}

    from dataclasses import replace
    from earlybird_scout.matcher import helpers
    from earlybird_scout.matcher.v2_config import CONFIG

    with (
        mock.patch.object(helpers, "engine", engine),
        mock.patch.object(helpers, "_engine_provider", None),
        mock.patch.object(helpers, "_adapter", adapter),
        mock.patch.object(v2, "CONFIG", replace(CONFIG, dims=4, jev_concurrency=1)),
        mock.patch.object(v2, "budgeted_client", return_value=_FakeClient()),
    ):
        counts = v2.run_once(engine, search_id=profile_id, adapter=adapter)
        assert counts[profile_id] == 1

        # Re-inserting same company + title within dedup window is skipped
        dup = MatchResult(
            job_id=posting_id,
            owner_id=profile_id,
            search_id=profile_id,
            application_url="https://boards.greenhouse.io/acme/jobs/100",
            application_provider="greenhouse",
            company_name="Acme",
            title="Senior Software Engineer",
            match_score=0.85,
            match_source=["semantic"],
            match_detail={"probabilities": {"field": 0.9, "requirements": 0.9, "role": 0.9}},
            search_levels="senior level",
            search_title="Software Engineer",
        )
        with engine.begin() as conn:
            assert adapter.write_matches(conn, [dup]) == 0
            needs_backfill = conn.execute(
                text("SELECT needs_backfill FROM search_profile WHERE id = :id"),
                {"id": profile_id},
            ).scalar_one()
            assert needs_backfill is False
