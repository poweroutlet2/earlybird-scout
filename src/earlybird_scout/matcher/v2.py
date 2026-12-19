"""Hybrid semantic + pairwise resume-to-job matching runner.

Failures leave postings and backfills eligible for retry on the next pass.
"""

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import timedelta
import heapq
from html import unescape
import json
import logging
import re
from time import monotonic
from typing import Any, Dict, Optional

import numpy as np
import requests
from sqlalchemy import bindparam, text

from earlybird_scout.common.db import is_sqlite, utcnow
from earlybird_scout.matcher import helpers
from earlybird_scout.matcher.adapters import MatcherAdapter
from earlybird_scout.matcher.match_strength import match_tier
from earlybird_scout.matcher.types import MatchResult
from earlybird_scout.matcher.v2_clients import (
    BudgetBusy as BudgetBusy,
    BudgetExhausted,
    Clients,
    ROLE_QUESTION_VERSION,
    digest,
    job_text,
    pair_state,
    role_state,
)
from earlybird_scout.matcher.v2_config import CONFIG

log = logging.getLogger(__name__)

SEARCH_LOCK_NAMESPACE = 7241814
RUN_LOCK_ID = 7241813
MATCH_GLOBAL_LOCK_ID = 7241812
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_US_WORD_RE = re.compile(r"\b(?:united states|usa)\b", re.IGNORECASE)


class SearchDeferred(RuntimeError):
    pass


class SnapshotChanged(RuntimeError):
    pass


class InputsUnchecked(RuntimeError):
    pass


def _owner_id(search: dict) -> int:
    owner_key = helpers.get_adapter().owner_key
    for key in (owner_key, "owner_id", "user_id", "id"):
        value = search.get(key)
        if value is not None:
            return value
    return 0


def semantic_eligible(job, sub):
    from earlybird_scout.matcher.filters import (
        _excluded_by,
        _level_matches,
        _location_matches,
    )

    return (
        _location_matches(job, sub)
        and _level_matches(job, sub)
        and not _excluded_by(job.title_lower, job.company_lower, sub.exclude)
    )


def candidates(
    jobs,
    search,
    similarities,
    backfill=False,
    threshold=None,
    heap=None,
    prepared_jobs=None,
):
    from earlybird_scout.matcher.filters import (
        _job_passes_filters,
        _prepare_job,
        _prepare_search,
    )

    sub = _prepare_search(search)
    titles = [("title", sub)] + [
        ("related_title", _prepare_search(dict(search, job_title=t)))
        for t in search.get("related_titles", [])
    ]
    sources = {}
    eligible = []
    for job in jobs:
        prepared = (
            _prepare_job(job) if prepared_jobs is None else prepared_jobs[job["id"]]
        )
        if prepared is None:
            continue
        for source, title_sub in titles:
            if _job_passes_filters(prepared, title_sub):
                sources.setdefault(job["id"], set()).add(source)
        if semantic_eligible(prepared, sub) and job["id"] in similarities:
            eligible.append((similarities[job["id"]], job["id"]))
    if backfill and heap is not None:
        for similarity, job_id in eligible:
            item = (similarity, -job_id)
            if len(heap) < CONFIG.top_k:
                heapq.heappush(heap, item)
            elif item > heap[0]:
                heapq.heapreplace(heap, item)
        return {key: sorted(value) for key, value in sources.items()}
    ranked = sorted(eligible, key=lambda x: (-x[0], x[1]))
    for similarity, job_id in ranked[: CONFIG.top_k] if backfill else ranked:
        if backfill or similarity >= (
            CONFIG.semantic_threshold if threshold is None else threshold
        ):
            sources.setdefault(job_id, set()).add("semantic")
    return {key: sorted(value) for key, value in sources.items()}


def embedding(conn, client, table, key, row_id, value, purpose, context, write=True):
    h = digest(value)
    row = (
        conn.execute(text(f"SELECT * FROM {table} WHERE {key}=:id"), dict(id=row_id))
        .mappings()
        .first()
    )
    if (
        row
        and row["text_hash"] == h
        and row["model"] == CONFIG.embedding_model
        and row["dims"] == CONFIG.dims
    ):
        return np.frombuffer(bytes(row["vector"]), dtype="<f2").astype(np.float32)
    vector = np.asarray(client.embed([value], purpose, context)[0], dtype="<f2")
    reset = ",semantic_cutoff=NULL" if table == "search_embedding" else ""
    if write:
        conn.execute(
            text(
                f"""INSERT INTO {table} ({key},model,dims,vector,text_hash) VALUES (:id,:model,:dims,:vector,:h)
            ON CONFLICT ({key}) DO UPDATE SET model=EXCLUDED.model,dims=EXCLUDED.dims,vector=EXCLUDED.vector,text_hash=EXCLUDED.text_hash{reset}"""
            ),
            dict(
                id=row_id,
                model=CONFIG.embedding_model,
                dims=CONFIG.dims,
                vector=vector.tobytes(),
                h=h,
            ),
        )
    return vector.astype(np.float32)


def embed_jobs(engine, jobs, client, write=True, cache=True):
    vectors = {}
    missing = []
    if not jobs:
        return vectors
    with engine.connect() as conn:
        if cache:
            stmt = text(
                "SELECT * FROM job_posting_embedding WHERE posting_id IN :ids"
            ).bindparams(bindparam("ids", expanding=True))
            rows = conn.execute(stmt, dict(ids=[j["id"] for j in jobs])).mappings()
        else:
            rows = []
        stored = {r["posting_id"]: r for r in rows}
    for job in jobs:
        row = stored.get(job["id"])
        if (
            row
            and row["model"] == CONFIG.embedding_model
            and row["dims"] == CONFIG.dims
            and row["text_hash"] == digest(job_text(job))
        ):
            vectors[job["id"]] = np.frombuffer(bytes(row["vector"]), dtype="<f2")
        else:
            missing.append(job)
    for start in range(0, len(missing), CONFIG.batch_size):
        batch = missing[start : start + CONFIG.batch_size]
        embedded = client.embed([job_text(j) for j in batch], "embedding_job")
        with engine.begin() as conn:
            for job, vector in zip(batch, embedded):
                packed = np.asarray(vector, dtype="<f2")
                vectors[job["id"]] = packed
                if write:
                    conn.execute(
                        text(
                            """INSERT INTO job_posting_embedding(posting_id,model,dims,vector,text_hash)
                        VALUES (:id,:model,:dims,:vector,:h) ON CONFLICT(posting_id) DO UPDATE SET
                        model=EXCLUDED.model,dims=EXCLUDED.dims,vector=EXCLUDED.vector,text_hash=EXCLUDED.text_hash"""
                        ),
                        dict(
                            id=job["id"],
                            model=CONFIG.embedding_model,
                            dims=CONFIG.dims,
                            vector=packed.tobytes(),
                            h=digest(job_text(job)),
                        ),
                    )
    return vectors


def _cached(conn, resume_hash, job_id, version, posting_hash, compute, write, deadline):
    params = dict(h=resume_hash, id=job_id, v=version, ph=posting_hash)
    row = (
        conn.execute(
            text(
                """SELECT score,detail FROM jev_pair_score WHERE resume_hash=:h AND posting_id=:id
        AND question_version=:v AND posting_hash=:ph"""
            ),
            params,
        )
        .mappings()
        .first()
    )
    if row:
        detail = row["detail"]
        if isinstance(detail, str):
            detail = json.loads(detail)
        return row["score"], detail
    if deadline is not None and monotonic() >= deadline:
        raise SearchDeferred("Fast scoring slice finished")
    score, detail = compute()
    if write:
        if is_sqlite(conn):
            conn.execute(
                text(
                    """INSERT INTO jev_pair_score(resume_hash,posting_id,question_version,posting_hash,score,detail)
                VALUES (:h,:id,:v,:ph,:score,:detail) ON CONFLICT(resume_hash,posting_id,question_version)
                DO UPDATE SET posting_hash=EXCLUDED.posting_hash,score=EXCLUDED.score,detail=EXCLUDED.detail,created_at=CURRENT_TIMESTAMP"""
                ),
                dict(params, score=score, detail=json.dumps(detail)),
            )
        else:
            conn.execute(
                text(
                    """INSERT INTO jev_pair_score(resume_hash,posting_id,question_version,posting_hash,score,detail)
                VALUES (:h,:id,:v,:ph,:score,CAST(:detail AS jsonb)) ON CONFLICT(resume_hash,posting_id,question_version)
                DO UPDATE SET posting_hash=EXCLUDED.posting_hash,score=EXCLUDED.score,detail=EXCLUDED.detail,created_at=now()"""
                ),
                dict(params, score=score, detail=json.dumps(detail)),
            )
    return score, detail


def with_role(detail, role):
    detail = detail or {}
    return dict(detail, probabilities=dict(detail.get("probabilities") or {}, role=role))


def score_pair(client, search, job):
    score, detail = client.score(search, job)
    return score, with_role(detail, client.score_role(search, job)[0])


def cached_score(engine, client, search, job, write=True, deadline=None):
    pair = pair_state(search, job)
    role = role_state(search, job)
    posting_hash = digest(pair["posting"])
    with engine.begin() as conn:
        score, detail = _cached(
            conn,
            digest(pair["candidate"]),
            job["id"],
            CONFIG.question_version + ":" + CONFIG.jev_model,
            posting_hash,
            lambda: client.score(search, job),
            write,
            deadline,
        )
    with engine.begin() as conn:
        role_score, _ = _cached(
            conn,
            digest(role["candidate"]),
            job["id"],
            ROLE_QUESTION_VERSION + ":" + CONFIG.jev_model,
            posting_hash,
            lambda: client.score_role(search, job),
            write,
            deadline,
        )
    return score, with_role(detail, role_score)


def semantic_cutoff(found, similarities):
    semantic = [
        similarities[i] for i, sources in found.items() if "semantic" in sources
    ]
    return min(semantic) if len(semantic) >= CONFIG.top_k else None


def save_cutoff(engine, search_id, found, similarities):
    fk = helpers.get_adapter().search_fk_col
    with engine.begin() as conn:
        conn.execute(
            text(f"UPDATE search_embedding SET semantic_cutoff=:c WHERE {fk}=:id"),
            dict(c=semantic_cutoff(found, similarities), id=search_id),
        )


def search_query(search):
    return "\n".join(
        [
            search["job_title"],
            *search.get("related_titles", []),
            search["resume_text"][: CONFIG.max_resume_chars],
        ]
    )


def flag_changed_inputs(engine, searches):
    """Searches whose title or resume text changed since last embedding need a fresh backfill."""
    adapter = helpers.get_adapter()
    fk = adapter.search_fk_col
    with engine.begin() as conn:
        for search in searches:
            if search["needs_backfill"]:
                continue
            stored = conn.execute(
                text(f"SELECT text_hash FROM search_embedding WHERE {fk}=:id"),
                dict(id=search["id"]),
            ).scalar()
            if stored != digest(search_query(search)):
                search["updated_at"] = adapter.mark_needs_backfill(
                    conn, search["id"], return_updated_at=True
                )
                search["needs_backfill"] = True


def snapshot_current(conn, search):
    return helpers.get_adapter().snapshot_current(
        conn, search, digest(search_query(search))
    )


def hold_search(conn, search):
    helpers.get_adapter().mark_needs_backfill(conn, search["id"])


def pause_without_resume(conn, search):
    helpers.get_adapter().on_missing_resume(conn, search)


def prepare_search(engine, client, search, backfill=False, write=True):
    adapter = helpers.get_adapter()
    data = helpers.search_to_match_data(search)
    data["related_titles"] = search.get("related_titles", [])
    if not (search.get("resume_text") or "").strip():
        raise ValueError(f"Search {search['id']} has no resume text")
    query = search_query(search)
    with engine.begin() as conn:
        vector = embedding(
            conn,
            client,
            "search_embedding",
            adapter.search_fk_col,
            search["id"],
            query,
            "embedding_search",
            dict(search, backfill=backfill),
            write,
        )
    return dict(
        search=search,
        data=data,
        vector=vector,
        found={},
        similarity={},
        heap=[],
        cutoff=None,
        backfill=backfill,
    )


def collect_chunk(state, jobs, vectors):
    vector = state["vector"]
    matrix = np.array([vectors[j["id"]] for j in jobs], dtype=np.float32)
    values = (
        matrix
        @ vector
        / np.maximum(np.linalg.norm(matrix, axis=1) * np.linalg.norm(vector), 1e-12)
    )
    similarities = {j["id"]: float(v) for j, v in zip(jobs, values)}
    found = candidates(
        jobs,
        state["data"],
        similarities,
        state["backfill"],
        state["cutoff"],
        state["heap"],
    )
    for job_id, sources in found.items():
        state["found"].setdefault(job_id, set()).update(sources)
        state["similarity"][job_id] = similarities[job_id]


def finish_candidates(engine, state, write=True):
    similarities = {
        -negative_id: similarity for similarity, negative_id in state["heap"]
    }
    for job_id in similarities:
        state["found"].setdefault(job_id, set()).add("semantic")
    found = {key: sorted(value) for key, value in state["found"].items()}
    if state["backfill"] and write:
        save_cutoff(engine, state["search"]["id"], found, similarities)
    state["similarity"].update(similarities)
    limit = CONFIG.max_scored_backfill
    if state["backfill"] and len(found) > limit:
        log.warning(
            "Search %s has %s candidates; scoring the %s most similar",
            state["search"]["id"],
            len(found),
            limit,
        )
        ranked = sorted(
            found,
            key=lambda i: ("semantic" not in found[i], -state["similarity"][i], i),
        )[:limit]
        found = {i: found[i] for i in ranked}
    return {
        i: found[i]
        for i in sorted(found, key=lambda i: (-state["similarity"].get(i, -1), i))
    }


def retrieve(
    engine,
    client,
    searches,
    backfill=False,
    write=True,
    limit=None,
    cache=True,
    index=None,
):
    if index is not None and backfill and limit is None and cache:
        if monotonic() >= index.retry_after:
            try:
                return index.retrieve(engine, client, searches, write=write)
            except Exception:
                log.exception("Posting index unavailable; using streaming retrieval")
    states = {}
    errors = {}
    for search in searches:
        try:
            tick = monotonic()
            states[search["id"]] = prepare_search(
                engine, client, search, backfill, write
            )
            log.info("Search %s embed=%.3fs", search["id"], monotonic() - tick)
        except Exception as exc:
            errors[search["id"]] = exc
    tick = monotonic()
    seen = []
    if states or not searches:
        for jobs in stream_jobs(engine, backfill=backfill, limit=limit):
            vectors = embed_jobs(engine, jobs, client, write, cache=cache)
            seen.extend(j["id"] for j in jobs)
            for key, state in list(states.items()):
                try:
                    collect_chunk(state, jobs, vectors)
                except Exception as exc:
                    errors[key] = exc
                    del states[key]
            if searches and not states:
                break
    log.info(
        "Retrieve searches=%s retrieve=%.3fs postings=%s",
        list(states),
        monotonic() - tick,
        len(seen),
    )
    return (
        {key: finish_candidates(engine, state, write) for key, state in states.items()},
        seen,
        errors,
    )


def unscoreable_pair(exc):
    if isinstance(exc, requests.HTTPError):
        return exc.response is not None and exc.response.status_code in (400, 413, 422)
    return isinstance(exc, (ValueError, KeyError, TypeError)) and not isinstance(
        exc, requests.RequestException
    )


def score_search(
    engine,
    client,
    search,
    jobs=None,
    vectors=None,
    backfill=False,
    write=True,
    found=None,
    cache=True,
    on_batch=None,
    time_limit=None,
):
    adapter = helpers.get_adapter()
    if found is None:
        state = prepare_search(engine, client, search, backfill, write)
        collect_chunk(state, jobs, vectors)
        found = finish_candidates(engine, state, write)
        by_id = {j["id"]: j for j in jobs}
        batches = [[by_id[i] for i in found if i in by_id]]
    else:
        batches = fetch_candidates(engine, found)
    deadline = None if time_limit is None else monotonic() + time_limit
    results = []
    attempted = failures = 0
    pending = []

    def score_job(job):
        if deadline is not None and monotonic() >= deadline:
            raise SearchDeferred("Fast scoring slice finished")
        return (
            cached_score(
                engine,
                client,
                dict(search, backfill=backfill),
                job,
                write,
                **({"deadline": deadline} if deadline is not None else {}),
            )
            if cache
            else score_pair(client, dict(search, backfill=backfill), job)
        )

    jobs_to_score = (job for batch in batches for job in batch if job["id"] in found)
    with ThreadPoolExecutor(max_workers=CONFIG.jev_concurrency) as executor:
        active = deque()

        def submit_one():
            job = next(jobs_to_score, None)
            if job is not None:
                active.append((job, executor.submit(score_job, job)))

        try:
            for _ in range(CONFIG.jev_concurrency):
                submit_one()
            while active:
                job, future = active.popleft()
                attempted += 1
                try:
                    score, detail = future.result()
                except SearchDeferred:
                    if pending and on_batch is not None:
                        on_batch(pending)
                    raise
                except Exception as exc:
                    if not unscoreable_pair(exc):
                        if pending and on_batch is not None:
                            on_batch(pending)
                        raise
                    failures += 1
                    log.warning(
                        "Skipping posting %s for search %s: %r",
                        job["id"],
                        search["id"],
                        exc,
                    )
                    if failures >= 3 and failures > 0.05 * attempted:
                        if pending and on_batch is not None:
                            on_batch(pending)
                        raise
                    submit_one()
                    continue
                detail = dict(detail, backfill=backfill)
                tier = match_tier(
                    detail.get("probabilities"),
                    score,
                    job.get("title"),
                    search.get("level"),
                    search.get("job_title"),
                )
                results.append(
                    dict(
                        job={
                            key: value
                            for key, value in job.items()
                            if key != "description"
                        },
                        sources=found[job["id"]],
                        score=score,
                        detail=detail,
                        insert=tier <= 2,
                        promote=tier <= 2 and bool(adapter.should_promote(search)),
                    )
                )
                if on_batch is not None:
                    pending.append(results[-1])
                    if len(pending) >= 5:
                        on_batch(pending)
                        pending = []
                submit_one()
        finally:
            for _, future in active:
                future.cancel()
    if pending and on_batch is not None:
        on_batch(pending)
    return results


def load_searches(conn, subscription_id=None):
    return helpers.get_adapter().load_searches(conn, search_id=subscription_id)


def _extract_embedding_prefix(description: str, length: int) -> str:
    return _HTML_TAG_RE.sub(" ", description or "")[:length]


def stream_jobs(
    engine,
    backfill=False,
    limit=None,
    chunk_size=None,
    embedding_only=False,
    ids=None,
):
    from earlybird_scout.matcher.config import (
        BOARD_MAX_JOB_AGE_DAYS,
        MATCHER_APPLICATION_PROVIDERS,
        MAX_JOB_AGE_DAYS,
    )

    size = CONFIG.chunk_size if chunk_size is None else chunk_size
    if size <= 0 or (limit is not None and limit <= 0):
        raise ValueError("Chunk size and limit must be positive")
    days = 30 if backfill else max(MAX_JOB_AGE_DAYS, BOARD_MAX_JOB_AGE_DAYS)
    sqlite = is_sqlite(engine)
    after_id = 0
    remaining = limit
    while remaining is None or remaining > 0:
        batch_limit = min(size, remaining) if remaining is not None else size
        if sqlite:
            cutoff = utcnow() - timedelta(days=days)
            clauses = [
                "id > :after_id",
                "closed_at IS NULL",
                "application_provider IN :providers",
                "date_posted >= :cutoff",
            ]
            params: Dict[str, Any] = dict(
                after_id=after_id,
                providers=list(MATCHER_APPLICATION_PROVIDERS),
                cutoff=cutoff,
                size=batch_limit,
            )
            if not backfill:
                clauses.append("matched = 0")
            bindparams = [bindparam("providers", expanding=True)]
            if ids is not None:
                if not ids:
                    break
                clauses.append("id IN :ids")
                params["ids"] = list(ids)
                bindparams.append(bindparam("ids", expanding=True))
            fields = "id, title, description"
            if not embedding_only:
                fields += (
                    ", company_name, location, is_remote, application_url, "
                    "application_provider, ats_board_token, date_posted"
                )
            stmt = text(
                f"SELECT {fields} FROM job_posting WHERE {' AND '.join(clauses)} "
                "ORDER BY id LIMIT :size"
            ).bindparams(*bindparams)
            with engine.connect() as conn:
                jobs = [dict(r) for r in conn.execute(stmt, params).mappings()]
            if not jobs:
                break
            for job in jobs:
                desc = job.pop("description", None) or ""
                cleaned = unescape(_HTML_TAG_RE.sub(" ", desc))
                job["embedding_text"] = cleaned[: CONFIG.job_text_length]
                if not embedding_only:
                    job["description_us"] = bool(_US_WORD_RE.search(desc))
            after_id = jobs[-1]["id"]
            if remaining is not None:
                remaining -= len(jobs)
            yield jobs
            continue

        prefix_sql = "left(regexp_replace(description, '<[^>]+>', ' ', 'g'), :text_length)"
        fields = f"id, title, {prefix_sql} AS embedding_prefix"
        if not embedding_only:
            fields += r""", company_name, location, is_remote, application_url,
                application_provider, ats_board_token, date_posted,
                coalesce(lower(description) ~ '\y(united states|usa)\y', false) AS description_us"""
        with engine.connect() as conn:
            jobs = [
                dict(r)
                for r in conn.execute(
                    text(
                        f"""
                SELECT {fields} FROM job_posting WHERE id > :after_id
                AND closed_at IS NULL AND application_provider=ANY(:providers)
                AND (:ids IS NULL OR id=ANY(:ids))
                AND date_posted >= now() - :days * interval '1 day'
                {"" if backfill else "AND matched=false"} ORDER BY id LIMIT :size
            """
                    ),
                    dict(
                        after_id=after_id,
                        ids=ids,
                        providers=list(MATCHER_APPLICATION_PROVIDERS),
                        days=days,
                        size=batch_limit,
                        text_length=CONFIG.job_text_length + 64,
                    ),
                ).mappings()
            ]
        if not jobs:
            break
        prefix_length = CONFIG.job_text_length + 64
        pending = jobs
        while pending:
            retry = []
            for job in pending:
                prefix = job.pop("embedding_prefix") or ""
                complete = len(prefix) < prefix_length
                safe_prefix = (
                    prefix
                    if complete
                    else re.sub(r"&(?:#[xX]?[0-9a-fA-F]*|[a-zA-Z0-9]*)$", "", prefix)
                )
                cleaned = unescape(safe_prefix)
                if not complete and len(cleaned) < CONFIG.job_text_length:
                    retry.append(job)
                else:
                    job["embedding_text"] = cleaned[: CONFIG.job_text_length]
            pending = retry
            if pending:
                prefix_length *= 2
                with engine.connect() as conn:
                    prefixes = dict(
                        conn.execute(
                            text(
                                f"SELECT id, {prefix_sql} FROM job_posting WHERE id=ANY(:ids)"
                            ),
                            dict(
                                ids=[j["id"] for j in pending],
                                text_length=prefix_length,
                            ),
                        ).all()
                    )
                for job in pending:
                    job["embedding_prefix"] = prefixes.get(job["id"])
        after_id = jobs[-1]["id"]
        if remaining is not None:
            remaining -= len(jobs)
        yield jobs


def fetch_candidates(engine, ids):
    ids = list(ids)
    sqlite = is_sqlite(engine)
    for start in range(0, len(ids), CONFIG.chunk_size):
        chunk = ids[start : start + CONFIG.chunk_size]
        with engine.connect() as conn:
            if sqlite:
                stmt = text(
                    "SELECT * FROM job_posting WHERE id IN :ids"
                ).bindparams(bindparam("ids", expanding=True))
                by_id = {
                    r["id"]: dict(r)
                    for r in conn.execute(stmt, dict(ids=chunk)).mappings()
                }
                yield [by_id[i] for i in chunk if i in by_id]
            else:
                yield [
                    dict(r)
                    for r in conn.execute(
                        text(
                            "SELECT * FROM job_posting WHERE id=ANY(:ids) ORDER BY array_position(CAST(:ids AS int[]), id)"
                        ),
                        dict(ids=chunk),
                    ).mappings()
                ]


@contextmanager
def search_lock(engine, search_id, connection=None):
    if is_sqlite(engine):
        yield True
        return
    with engine.connect() if connection is None else nullcontext(connection) as conn:
        acquired = conn.execute(
            text("SELECT pg_try_advisory_lock(:ns, :id)"),
            dict(ns=SEARCH_LOCK_NAMESPACE, id=search_id),
        ).scalar()
        conn.commit()
        try:
            yield bool(acquired)
        finally:
            if acquired:
                try:
                    conn.execute(
                        text("SELECT pg_advisory_unlock(:ns, :id)"),
                        dict(ns=SEARCH_LOCK_NAMESPACE, id=search_id),
                    )
                    conn.commit()
                except Exception:
                    conn.invalidate()
                    log.warning(
                        "Could not release search %s lock; closed connection",
                        search_id,
                        exc_info=True,
                    )


def insert_results(conn, search, results):
    owner_id = _owner_id(search)
    matches = [
        MatchResult(
            job_id=r["job"]["id"],
            owner_id=owner_id,
            application_url=r["job"]["application_url"],
            application_provider=r["job"]["application_provider"],
            title=r["job"]["title"],
            company_name=r["job"]["company_name"],
            ats_board_token=r["job"]["ats_board_token"],
            search_id=search["id"],
            match_score=r["score"],
            match_source=r["sources"],
            match_detail=r["detail"],
            search_levels=search.get("level"),
            search_title=search.get("job_title"),
        )
        for r in results
        if r["insert"]
    ]
    return helpers.get_adapter().write_matches(conn, matches)


def lock_match_user(conn, search):
    if is_sqlite(conn):
        return
    conn.execute(text("SELECT pg_advisory_xact_lock(:id)"), {"id": MATCH_GLOBAL_LOCK_ID})
    conn.execute(
        text("SELECT pg_advisory_xact_lock(:ns, :uid)"),
        {"ns": helpers.OWNER_LOCK_NAMESPACE, "uid": _owner_id(search)},
    )


def incremental_insert(engine, search, results):
    with engine.begin() as conn:
        lock_match_user(conn, search)
        changed = not snapshot_current(conn, search)
        if changed:
            hold_search(conn, search)
        else:
            count = insert_results(conn, search, results)
    if changed:
        raise SnapshotChanged("Search changed during scoring")
    return count


def run():
    engine = helpers.get_engine_instance()
    if is_sqlite(engine):
        _run()
        return
    with engine.connect() as lock_conn:
        if not lock_conn.execute(
            text("SELECT pg_try_advisory_lock(:id)"), dict(id=RUN_LOCK_ID)
        ).scalar():
            log.info("Another matching v2 run holds the lock; skipping")
            return
        lock_conn.commit()
        try:
            _run()
        finally:
            lock_conn.execute(
                text("SELECT pg_advisory_unlock(:id)"), dict(id=RUN_LOCK_ID)
            )
            lock_conn.commit()


def reconcile_scores(conn, search, results):
    helpers.get_adapter().reconcile_scores(conn, search, results)


def has_resume(search):
    return bool((search.get("resume_text") or "").strip())


def record_failure(engine, search, exc):
    """Log a failed run; return False once the consecutive failure limit is reached."""
    fk = helpers.get_adapter().search_fk_col
    with engine.begin() as conn:
        conn.execute(
            text(
                f"INSERT INTO match_run({fk},backfill,matches,error) VALUES (:id,:b,0,:e)"
            ),
            dict(id=search["id"], b=bool(search["needs_backfill"]), e=repr(exc)[:500]),
        )
        recent = (
            conn.execute(
                text(
                    f"SELECT error FROM match_run WHERE {fk}=:id ORDER BY id DESC LIMIT :n"
                ),
                dict(id=search["id"], n=CONFIG.max_search_failures),
            )
            .scalars()
            .all()
        )
    return not (
        len(recent) == CONFIG.max_search_failures and all(e is not None for e in recent)
    )


def budgeted_client(engine, searches):
    """Cap paid calls at the rolling 24h matcher budget, overall and per owner."""
    with engine.connect() as conn:
        spent, owner_spent = helpers.get_adapter().query_ai_spend_24h(conn)
    search_count = (
        searches if isinstance(searches, int) else sum(has_resume(s) for s in searches)
    )
    limit = max(CONFIG.daily_budget, CONFIG.daily_budget_per_search * search_count)
    client = Clients(
        engine,
        budget=max(limit - float(spent), 0.0),
        user_budget=CONFIG.owner_daily_budget,
        user_spent=owner_spent,
    )
    client.search_count = search_count
    client.synchronize_budget = True
    return client


def _run():
    engine = helpers.get_engine_instance()
    adapter = helpers.get_adapter()
    adapter.on_before_ongoing_run(engine)
    promote = True
    try:
        _match()
    except InputsUnchecked:
        promote = False
        raise
    finally:
        if promote:
            adapter.on_matches_written()


def _match(subscription_id=None):
    engine = helpers.get_engine_instance()
    adapter = helpers.get_adapter()
    try:
        with engine.connect() as conn:
            searches = load_searches(conn)
    except Exception as exc:
        raise InputsUnchecked("Could not load searches") from exc
    backfill_ids = set()
    if subscription_id is None:
        backfill_ids = {
            s["id"] for s in searches if s["needs_backfill"] and has_resume(s)
        }
        searches = [s for s in searches if s["id"] not in backfill_ids]
    else:
        searches = [s for s in searches if s["id"] == subscription_id]

    skipped = False
    ongoing = None
    seen = set()
    size = 1 if subscription_id is not None else 8
    for start in range(0, len(searches), size):
        group = searches[start : start + size]
        with engine.connect() as lock_conn, ExitStack() as stack:
            ids = [
                s["id"]
                for s in group
                if stack.enter_context(search_lock(engine, s["id"], lock_conn))
            ]
            seen.update(ids)
            busy = len(ids) != len(group)
            skipped = skipped or busy
            if not ids:
                continue
            outcome = _match_locked(ids, subscription_id is not None, skipped=busy)
            if outcome is None:
                skipped = True
            else:
                posting_ids, failed = outcome
                if posting_ids is not None:
                    ongoing = (
                        set(posting_ids)
                        if ongoing is None
                        else ongoing.intersection(posting_ids)
                    )
                skipped = skipped or failed
    if subscription_id is None and not skipped and ongoing:
        with engine.begin() as conn:
            if unseen_searches_will_backfill(conn, seen):
                adapter.mark_jobs_matched(conn, sorted(ongoing))


def unseen_searches_will_backfill(conn, seen):
    adapter = helpers.get_adapter()
    sqlite = is_sqlite(conn)
    for search in load_searches(conn):
        if search["id"] in seen or not has_resume(search):
            continue
        if not search["needs_backfill"]:
            return False
        if not sqlite and not conn.execute(
            text("SELECT pg_try_advisory_xact_lock(:ns, :id)"),
            dict(ns=SEARCH_LOCK_NAMESPACE, id=search["id"]),
        ).scalar():
            return False
        if not adapter.is_needs_backfill(conn, search["id"]):
            return False
    return True


def _match_locked(search_ids, fast=False, skipped=False):
    search_started = monotonic()
    engine = helpers.get_engine_instance()
    adapter = helpers.get_adapter()
    fk = adapter.search_fk_col
    try:
        with engine.connect() as conn:
            searches = load_searches(conn)
    except Exception as exc:
        raise InputsUnchecked("Could not load searches") from exc
    active_searches = searches
    searches = [s for s in searches if s["id"] in search_ids]
    failed = skipped or len(searches) != len(search_ids)
    if fast:
        searches = [s for s in searches if s["needs_backfill"]]
    for search in searches:
        if has_resume(search):
            continue
        if search.get("has_resume_upload"):
            with engine.begin() as conn:
                hold_search(conn, search)
            log.warning("Search %s has no readable resume text; skipping", search["id"])
            continue
        log.info(
            "Pausing search %s: owner %s has no resume",
            search["id"],
            _owner_id(search),
        )
        with engine.begin() as conn:
            pause_without_resume(conn, search)
    searches = [s for s in searches if has_resume(s)]
    try:
        flag_changed_inputs(engine, searches)
    except Exception as exc:
        raise InputsUnchecked("Could not check for changed search inputs") from exc
    if not fast:
        ongoing = [s for s in searches if not s["needs_backfill"]]
        failed = failed or len(ongoing) != len(searches)
        searches = ongoing
    if not searches:
        return None, failed

    from earlybird_scout.matcher.memory_index import fast_index

    client = budgeted_client(engine, active_searches)
    try:
        found, posting_ids, errors = retrieve(
            engine, client, searches, fast, index=fast_index if fast else None
        )
    except BudgetBusy:
        log.info("Spend reservation busy; cached retrieval will resume soon")
        if fast:
            raise
        return
    except BudgetExhausted:
        log.error("Matcher AI budget unavailable; deferring this run")
        if fast:
            raise
        return
    for search in searches:
        try:
            if search["id"] in errors:
                raise errors[search["id"]]
            started = monotonic()
            insert_seconds = 0.0
            inserted = 0

            def publish(batch):
                nonlocal insert_seconds, inserted
                tick = monotonic()
                batch_inserted = incremental_insert(engine, search, batch)
                inserted += batch_inserted
                insert_seconds += monotonic() - tick
                log.info(
                    "Search %s incremental matches=%s elapsed=%.3fs",
                    search["id"],
                    batch_inserted,
                    monotonic() - search_started,
                )

            results = score_search(
                engine,
                client,
                search,
                backfill=fast,
                found=found[search["id"]],
                **({"on_batch": publish, "time_limit": CONFIG.fast_slice_seconds} if fast else {}),
            )
            score_seconds = monotonic() - started - insert_seconds
            final_insert_started = monotonic()
            with engine.begin() as conn:
                lock_match_user(conn, search)
                if not snapshot_current(conn, search):
                    hold_search(conn, search)
                    failed = True
                    continue
                count = inserted + insert_results(conn, search, results)
                reconcile_scores(conn, search, results)
                conn.execute(
                    text(
                        f"INSERT INTO match_run({fk},backfill,matches) VALUES (:id,:b,:n)"
                    ),
                    dict(id=search["id"], b=fast, n=count),
                )
                if fast:
                    adapter.clear_needs_backfill(
                        conn, search["id"], search.get("search_revision", 0)
                    )
            insert_seconds += monotonic() - final_insert_started
            log.info(
                "Search %s score=%.3fs insert=%.3fs cost_usd=%.6f",
                search["id"],
                score_seconds,
                insert_seconds,
                client.spent,
            )
        except SnapshotChanged:
            failed = True
            log.info(
                "Search %s changed during scoring; retrying current inputs",
                search["id"],
            )
        except SearchDeferred:
            failed = True
            log.info(
                "Search %s yielded scoring slice; cached pairs will resume",
                search["id"],
            )
        except BudgetBusy:
            failed = True
            log.info(
                "Search %s reservation busy; cached pairs will resume soon",
                search["id"],
            )
            if fast:
                raise
        except BudgetExhausted:
            log.error(
                "Matcher AI budget unavailable; deferring search %s", search["id"]
            )
            failed = True
            if fast:
                raise
        except Exception as exc:
            log.exception("Search %s failed; retaining retry eligibility", search["id"])
            if record_failure(engine, search, exc):
                failed = True
            else:
                log.error(
                    "Search %s failed %s runs in a row; requesting backfill",
                    search["id"],
                    CONFIG.max_search_failures,
                )
                with engine.begin() as conn:
                    adapter.mark_needs_backfill(conn, search["id"])
    return (None if fast else posting_ids), failed


def run_once(
    engine: Any = None,
    search_id: Optional[int] = None,
    index: Any = None,
    adapter: Optional[MatcherAdapter] = None,
) -> Dict[int, int]:
    """Run one CLI/MCP matching pass over active profiles."""
    active_engine = engine or helpers.get_engine_instance()
    active_adapter = adapter or helpers.get_adapter()
    with active_engine.connect() as conn:
        searches = active_adapter.load_searches(conn, search_id=search_id)
    searches = [s for s in searches if has_resume(s)]
    if not searches:
        return {}
    flag_changed_inputs(active_engine, searches)
    client = budgeted_client(active_engine, searches)
    counts: Dict[int, int] = {}
    last_error: Optional[Exception] = None
    for search in searches:
        try:
            backfill = bool(search.get("needs_backfill"))
            found, _, errors = retrieve(
                active_engine, client, [search], backfill=backfill, index=index
            )
            if search["id"] in errors:
                raise errors[search["id"]]
            results = score_search(
                active_engine,
                client,
                search,
                backfill=backfill,
                found=found[search["id"]],
            )
            with active_engine.begin() as conn:
                written = insert_results(conn, search, results)
                reconcile_scores(conn, search, results)
                conn.execute(
                    text(
                        f"INSERT INTO match_run({active_adapter.search_fk_col},backfill,matches) "
                        "VALUES (:id,:b,:n)"
                    ),
                    dict(id=search["id"], b=backfill, n=written),
                )
                if backfill:
                    active_adapter.clear_needs_backfill(
                        conn, search["id"], search.get("search_revision", 0)
                    )
            counts[search["id"]] = written
        except (BudgetExhausted, BudgetBusy):
            raise
        except Exception as exc:
            last_error = exc
            log.exception("run_once failed for search %s", search["id"])
            try:
                record_failure(active_engine, search, exc)
            except Exception:
                log.exception("Could not record failure for search %s", search["id"])
    if counts:
        active_adapter.on_matches_written(search_id=search_id)
    if last_error is not None and (search_id is not None or not counts):
        raise last_error
    return counts


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description="Run semantic matching")
    parser.add_argument("--profile-id", type=int, default=None)
    args = parser.parse_args()
    if args.profile_id is not None:
        counts = run_once(helpers.get_engine_instance(), search_id=args.profile_id)
        log.info("Match run complete: %s", json.dumps(counts))
    else:
        run()


if __name__ == "__main__":
    main()
