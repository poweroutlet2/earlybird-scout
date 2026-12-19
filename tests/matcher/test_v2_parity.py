"""Parity tests for v2 matcher, float16 embeddings, pair caching, budgeting, memory index, and fast loop."""

from dataclasses import replace
from datetime import datetime, timezone
from unittest.mock import MagicMock

import numpy as np
import pytest
from sqlalchemy import text

from earlybird_scout.common.config import get_engine
from earlybird_scout.common.db import url_hash
from earlybird_scout.matcher import fast, helpers, v2
from earlybird_scout.matcher.adapters import EarlybirdScoutAdapter
from earlybird_scout.matcher.memory_index import PostingIndex
from earlybird_scout.matcher.v2_clients import Clients
from earlybird_scout.matcher.v2_config import CONFIG


def _seed_sqlite_profile_and_postings(engine):
    now = datetime.now(timezone.utc)
    with engine.begin() as conn:
        pid = conn.execute(
            text(
                """
                INSERT INTO search_profile
                    (name, job_title, resume_text, level, remote_ok, metros, related_titles, active, needs_backfill)
                VALUES
                    ('Data Infra', 'Data Engineer', 'Python PySpark Databricks SQL', 'senior level', 1, '[]', '["Analytics Engineer"]', 1, 1)
                RETURNING id
                """
            )
        ).scalar_one()
        j1 = conn.execute(
            text(
                """
                INSERT INTO job_posting
                    (application_url, application_url_hash, source, title, location, is_remote,
                     date_posted, application_provider, company_name, description, ats_provider, ats_board_token, ats_job_id)
                VALUES
                    (:url, :h, 'ats_board', 'Senior Data Engineer', 'Remote, United States', 1,
                     :dt, 'greenhouse', 'Acme', '<p>Build PySpark pipelines in the United States.</p>', 'greenhouse', 'acme', '1')
                RETURNING id
                """
            ),
            {"url": "https://boards.greenhouse.io/acme/jobs/1", "h": url_hash("https://boards.greenhouse.io/acme/jobs/1"), "dt": now},
        ).scalar_one()
        j2 = conn.execute(
            text(
                """
                INSERT INTO job_posting
                    (application_url, application_url_hash, source, title, location, is_remote,
                     date_posted, application_provider, company_name, description, ats_provider, ats_board_token, ats_job_id)
                VALUES
                    (:url, :h, 'ats_board', 'Senior Data Engineer', 'Remote, US', 1,
                     :dt, 'ashby', 'Beta', '<p>Databricks and SQL systems.</p>', 'ashby', 'beta', '2')
                RETURNING id
                """
            ),
            {"url": "https://jobs.ashbyhq.com/beta/2", "h": url_hash("https://jobs.ashbyhq.com/beta/2"), "dt": now},
        ).scalar_one()
    return pid, j1, j2


class _FakeClient:
    def __init__(self, dims=4):
        self.dims = dims
        self.embed_calls = 0
        self.score_calls = 0
        self.role_calls = 0
        self.spent = 0.01

    def embed(self, texts, purpose, context=None):
        self.embed_calls += len(texts)
        vec = np.ones(self.dims, dtype=np.float32)
        vec /= np.linalg.norm(vec)
        return np.tile(vec.astype("<f2"), (len(texts), 1))

    def score(self, candidate, job):
        self.score_calls += 1
        assert "job_title" in candidate and "remote_ok" in candidate
        return 0.9, {"probabilities": {"field": 0.95, "requirements": 0.95}}

    def score_role(self, candidate, job):
        self.role_calls += 1
        return 0.95, {"probabilities": {"role": 0.95}}


def test_sqlite_v2_float16_embeddings_pair_cache_reconcile_and_budget(tmp_path, monkeypatch):
    db_url = f"sqlite:///{tmp_path / 'parity.db'}"
    engine = get_engine(db_url=db_url)
    adapter = EarlybirdScoutAdapter()
    monkeypatch.setattr(helpers, "engine", engine)
    monkeypatch.setattr(helpers, "_engine_provider", None)
    monkeypatch.setattr(helpers, "_adapter", adapter)
    monkeypatch.setattr(v2, "CONFIG", replace(CONFIG, dims=4, top_k=2, jev_concurrency=1))

    pid, j1, j2 = _seed_sqlite_profile_and_postings(engine)
    fake = _FakeClient(dims=4)

    with engine.connect() as conn:
        searches = v2.load_searches(conn, pid)
    assert len(searches) == 1
    search = searches[0]

    # stream_jobs strips HTML and detects US description on SQLite
    batches = list(v2.stream_jobs(engine, backfill=True))
    assert len(batches) == 1 and len(batches[0]) == 2
    assert "<p>" not in batches[0][0]["embedding_text"]
    assert batches[0][0]["description_us"] is True

    # <f2 float16 storage roundtrip (4 dims * 2 bytes = 8 bytes)
    vectors = v2.embed_jobs(engine, batches[0], fake, write=True)
    assert vectors[j1].dtype == np.dtype("<f2")
    with engine.connect() as conn:
        raw_vec = conn.execute(
            text("SELECT vector FROM job_posting_embedding WHERE posting_id = :id"),
            {"id": j1},
        ).scalar_one()
    assert len(bytes(raw_vec)) == 8
    # Re-embedding hits cache
    before_calls = fake.embed_calls
    v2.embed_jobs(engine, batches[0], fake, write=True)
    assert fake.embed_calls == before_calls

    # fetch_candidates preserves requested order on SQLite
    fetched = list(v2.fetch_candidates(engine, [j2, j1]))
    assert [j["id"] for j in fetched[0]] == [j2, j1]

    # jev_pair_score caches both pair and role scores
    job_row = fetched[0][1]
    score1, detail1 = v2.cached_score(engine, fake, search, job_row, write=True)
    score2, detail2 = v2.cached_score(engine, fake, search, job_row, write=True)
    assert score1 == score2 == 0.9
    assert detail1["probabilities"]["role"] == detail2["probabilities"]["role"] == 0.95
    assert fake.score_calls == 1 and fake.role_calls == 1

    # PostingIndex refresh + retrieve works on SQLite
    idx = PostingIndex(refresh_seconds=1, max_postings=100)
    monkeypatch.setattr("earlybird_scout.matcher.memory_index.CONFIG", replace(CONFIG, dims=4, top_k=2))
    found, seen_ids, errors = idx.retrieve(engine, fake, [search], write=True)
    assert not errors
    assert set(seen_ids) == {j1, j2}
    assert j1 in found[pid] and j2 in found[pid]

    # run_once writes matches, match_run, and clears needs_backfill
    monkeypatch.setattr(v2, "budgeted_client", lambda eng, s: fake)
    counts = v2.run_once(engine, search_id=pid, index=idx, adapter=adapter)
    assert counts[pid] == 2
    with engine.connect() as conn:
        assert adapter.is_needs_backfill(conn, pid) is False
        assert conn.execute(text("SELECT count(*) FROM job_match")).scalar_one() == 2

    # fast.poll discovers pending backfills and skips recent errored runs
    with engine.begin() as conn:
        adapter.mark_needs_backfill(conn, pid)
        assert adapter.find_pending_backfill_ids(conn) == [pid]
        conn.execute(
            text("INSERT INTO match_run (search_profile_id, backfill, matches, error) VALUES (:id, 1, 0, 'boom')"),
            {"id": pid},
        )
        assert adapter.find_pending_backfill_ids(conn) == []

    # reconcile_scores clears stale match_score on rows missing from backfill
    with engine.begin() as conn:
        adapter.reconcile_scores(
            conn,
            {**search, "needs_backfill": True},
            [{"job": {"id": j1}, "score": 0.77, "detail": {"probabilities": {"role": 0.8}}}],
        )
        scores = dict(
            conn.execute(text("SELECT job_posting_id, match_score FROM job_match")).all()
        )
    assert scores[j1] == pytest.approx(0.77)
    assert scores[j2] is None


def test_ai_usage_and_budgeted_client_on_sqlite(tmp_path, monkeypatch):
    db_url = f"sqlite:///{tmp_path / 'budget.db'}"
    engine = get_engine(db_url=db_url)
    adapter = EarlybirdScoutAdapter()
    monkeypatch.setattr(helpers, "engine", engine)
    monkeypatch.setattr(helpers, "_adapter", adapter)

    with engine.begin() as conn:
        usage_id = adapter.log_ai_usage(
            conn,
            purpose="embedding_job",
            provider="openrouter",
            model="mongodb/voyage-4-lite",
            input_tokens=100,
            output_tokens=0,
            cost_usd=0.25,
            context={"id": 7},
            metadata_json='{"count": 1}',
        )
    assert usage_id is not None

    client = v2.budgeted_client(engine, 1)
    assert isinstance(client, Clients)
    assert client.budget == pytest.approx(CONFIG.daily_budget - 0.25)
    assert client.user_spent[7] == pytest.approx(0.25)


def test_fast_process_search_triggers_adapter_hook(monkeypatch):
    match_mock = MagicMock()
    written_mock = MagicMock()
    adapter = MagicMock()
    adapter.on_matches_written = written_mock
    monkeypatch.setattr(v2, "_match", match_mock)
    monkeypatch.setattr(helpers, "get_adapter", lambda: adapter)

    assert fast.process_search(42) == 0
    match_mock.assert_called_once_with(subscription_id=42)
    written_mock.assert_called_once_with(search_id=42)
