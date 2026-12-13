"""Bounded, process-local backfill snapshot for the fast matcher."""

from datetime import timedelta
import logging
import os
import resource
from threading import RLock
from time import monotonic

import numpy as np
from sqlalchemy import bindparam, text

from earlybird_scout.common.db import is_sqlite, utcnow
from earlybird_scout.matcher import v2
from earlybird_scout.matcher.config import MATCHER_APPLICATION_PROVIDERS
from earlybird_scout.matcher.filters import _prepare_job
from earlybird_scout.matcher.v2_clients import digest, job_text
from earlybird_scout.matcher.v2_config import CONFIG

log = logging.getLogger(__name__)


class PostingIndex:
    def __init__(self, refresh_seconds=30, max_postings=250_000):
        self.refresh_seconds = refresh_seconds
        self.max_postings = max_postings
        self.lock = RLock()
        self.refreshed = float("-inf")
        self.retry_after = 0
        self.versions = {}
        self.rows = {}
        self.snapshot = ([], {}, np.empty((0, CONFIG.dims), np.float32), np.empty(0))

    def refresh(self, engine, client, write=True, force=False):
        with self.lock:
            if monotonic() < self.retry_after:
                raise RuntimeError("Posting index refresh cooling down")
            try:
                return self._refresh(engine, client, write, force=force)
            except Exception:
                self.retry_after = monotonic() + self.refresh_seconds
                raise

    def _refresh(self, engine, client, write=True, force=False):
        with self.lock:
            if not force and monotonic() - self.refreshed < self.refresh_seconds:
                return self.snapshot
            started = monotonic()
            # xmin catches updates even when writers do not maintain updated_at.
            with engine.connect() as conn:
                if is_sqlite(conn):
                    cutoff = utcnow() - timedelta(days=30)
                    ver_stmt = text(
                        """
                        SELECT j.id, CAST(j.updated_at AS TEXT) AS posting_version,
                               e.text_hash AS embedding_version
                        FROM job_posting j LEFT JOIN job_posting_embedding e ON e.posting_id=j.id
                        WHERE j.closed_at IS NULL AND j.application_provider IN :providers
                          AND j.date_posted >= :cutoff
                        """
                    ).bindparams(bindparam("providers", expanding=True))
                    ver_params = dict(
                        providers=list(MATCHER_APPLICATION_PROVIDERS), cutoff=cutoff
                    )
                else:
                    ver_stmt = text(
                        """
                        SELECT j.id, j.xmin::text AS posting_version,
                               e.xmin::text AS embedding_version
                        FROM job_posting j LEFT JOIN job_posting_embedding e ON e.posting_id=j.id
                        WHERE j.closed_at IS NULL AND j.application_provider=ANY(:providers)
                          AND j.date_posted >= now() - interval '30 days'
                        """
                    )
                    ver_params = dict(providers=list(MATCHER_APPLICATION_PROVIDERS))
                versions = {
                    r.id: (r.posting_version, r.embedding_version)
                    for r in conn.execute(ver_stmt, ver_params)
                }
            if len(versions) > self.max_postings:
                raise MemoryError(f"Posting index exceeds {self.max_postings} postings")
            changed = [
                i for i, version in versions.items() if self.versions.get(i) != version
            ]
            rows = {i: row for i, row in self.rows.items() if i in versions}
            if changed:
                for i in changed:
                    rows.pop(i, None)
                for jobs in v2.stream_jobs(
                    engine, backfill=True, ids=changed if self.rows else None
                ):
                    vectors = v2.embed_jobs(engine, jobs, client, write=write)
                    for job in jobs:
                        text_hash = digest(job_text(job))
                        job.pop("embedding_text", None)
                        rows[job["id"]] = (
                            job,
                            _prepare_job(job),
                            vectors[job["id"]],
                            text_hash,
                        )
                # A posting can close between the version scan and the fetch.
                for i in changed:
                    if i not in rows:
                        versions.pop(i, None)
            if changed or rows.keys() != self.rows.keys():
                ordered = [rows[i] for i in sorted(rows)]
                jobs = [r[0] for r in ordered]
                prepared = {r[0]["id"]: r[1] for r in ordered}
                matrix = np.array([r[2] for r in ordered], dtype=np.float32).reshape(
                    -1, CONFIG.dims
                )
                norms = np.linalg.norm(matrix, axis=1)
                self.snapshot = jobs, prepared, matrix, norms
            self.rows, self.versions = rows, versions
            self.refreshed = monotonic()
            log.info(
                "Posting index refresh=%.3fs postings=%s changed=%s peak_rss_mib=%.1f matrix_mib=%.1f",
                monotonic() - started,
                len(rows),
                len(changed),
                resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
                self.snapshot[2].nbytes / 1024**2,
            )
            return self.snapshot

    def retrieve(self, engine, client, searches, write=True):
        # Under the search lock, include postings marked matched before backfill began.
        jobs, prepared, matrix, norms = self.refresh(engine, client, write, force=True)
        found, errors = {}, {}
        started = monotonic()
        for search in searches:
            try:
                state = v2.prepare_search(engine, client, search, True, write)
                vector = state["vector"]
                # Preserve the streaming path's float32 operations and chunk shape,
                # including tie behavior at the semantic top-k boundary.
                for start in range(0, len(jobs), CONFIG.chunk_size):
                    chunk = jobs[start : start + CONFIG.chunk_size]
                    values = (
                        matrix[start : start + CONFIG.chunk_size]
                        @ vector
                        / np.maximum(
                            norms[start : start + CONFIG.chunk_size]
                            * np.linalg.norm(vector),
                            1e-12,
                        )
                    )
                    similarities = {j["id"]: float(v) for j, v in zip(chunk, values)}
                    selected = v2.candidates(
                        chunk,
                        state["data"],
                        similarities,
                        True,
                        state["cutoff"],
                        state["heap"],
                        prepared,
                    )
                    for i, sources in selected.items():
                        state["found"].setdefault(i, set()).update(sources)
                        state["similarity"][i] = similarities[i]
                found[search["id"]] = v2.finish_candidates(engine, state, write)
            except Exception as exc:
                errors[search["id"]] = exc
        log.info(
            "Indexed retrieve searches=%s retrieve=%.3fs postings=%s",
            list(found),
            monotonic() - started,
            len(jobs),
        )
        return found, [j["id"] for j in jobs], errors


fast_index = PostingIndex(
    refresh_seconds=max(1, float(os.getenv("MATCH_FAST_INDEX_REFRESH_SECONDS", "30"))),
    max_postings=max(1, int(os.getenv("MATCH_FAST_INDEX_MAX_POSTINGS", "250000"))),
)
