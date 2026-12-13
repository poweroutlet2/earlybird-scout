"""Semantic and hybrid resume-to-job matching engine."""

from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import argparse
from datetime import timedelta
import hashlib
import json
import re
from typing import Any, Callable, Dict, List, Optional

import numpy as np
from sqlalchemy import bindparam, text

from earlybird_scout.common.db import utcnow
from earlybird_scout.common.logging import get_logger
from earlybird_scout.matcher import helpers, v2_clients, v2_config
from earlybird_scout.matcher.adapters import MatcherAdapter
from earlybird_scout.matcher.config import (
    AGGREGATOR_COMPANIES,
    BOARD_MAX_JOB_AGE_DAYS,
    MATCHER_APPLICATION_PROVIDERS,
    MAX_JOB_AGE_DAYS,
)
from earlybird_scout.matcher.filters import job_matches_search
from earlybird_scout.matcher.match_strength import match_tier
from earlybird_scout.matcher.types import MatchResult

logger = get_logger("earlybird_scout-matcher")

_WS_RE = re.compile(r"\s+")
_HTML_TAG_RE = re.compile(r"<[^>]+>")


def clean_description(value: str) -> str:
    return _WS_RE.sub(" ", _HTML_TAG_RE.sub(" ", value or "")).strip()


def text_hash(value: str) -> str:
    return hashlib.sha256((value or "").encode("utf-8")).hexdigest()[:32]


def posting_embed_text(job: dict) -> str:
    parts = [
        job.get("title") or "",
        job.get("company_name") or "",
        job.get("location") or "",
        clean_description(job.get("description") or ""),
    ]
    joined = _WS_RE.sub(" ", " | ".join(p for p in parts if p)).strip()
    return joined[: v2_config.CONFIG.job_text_length]


def search_embed_text(search: dict) -> str:
    parts = [
        search.get("job_title") or "",
        search.get("level") or "",
        " ".join(search.get("related_titles") or []),
        search.get("resume_text") or "",
    ]
    return _WS_RE.sub(" ", " | ".join(p for p in parts if p)).strip()[:4000]


def pack_vector(vec: np.ndarray) -> bytes:
    arr = np.asarray(vec, dtype=np.float32)
    norm = float(np.linalg.norm(arr))
    if norm > 0:
        arr = arr / norm
    return arr.tobytes()


def unpack_vector(raw: bytes | memoryview) -> np.ndarray:
    return np.frombuffer(bytes(raw), dtype=np.float32)


def embed_new_postings(engine, limit: int = 2000) -> int:
    cutoff = utcnow() - timedelta(days=max(MAX_JOB_AGE_DAYS, BOARD_MAX_JOB_AGE_DAYS))
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT jp.id, jp.title, jp.company_name, jp.location, jp.description
                FROM job_posting jp
                LEFT JOIN job_posting_embedding e ON e.posting_id = jp.id
                WHERE jp.closed_at IS NULL
                  AND jp.application_provider IN :providers
                  AND jp.date_posted >= :cutoff
                  AND e.posting_id IS NULL
                ORDER BY jp.date_posted DESC
                LIMIT :limit
                """
            ).bindparams(bindparam("providers", expanding=True)),
            {
                "providers": list(MATCHER_APPLICATION_PROVIDERS),
                "cutoff": cutoff,
                "limit": limit,
            },
        ).mappings()
        jobs = [dict(r) for r in rows]

    if not jobs:
        return 0

    embedded = 0
    batch_size = v2_config.CONFIG.batch_size
    for start in range(0, len(jobs), batch_size):
        batch = jobs[start : start + batch_size]
        texts = [posting_embed_text(j) for j in batch]
        vectors = v2_clients.embed_texts(texts)
        with engine.begin() as conn:
            for job, txt, vec in zip(batch, texts, vectors):
                conn.execute(
                    text(
                        """
                        INSERT INTO job_posting_embedding (posting_id, model, dims, vector, text_hash)
                        VALUES (:id, :model, :dims, :vec, :h)
                        ON CONFLICT (posting_id) DO UPDATE SET
                            model = EXCLUDED.model,
                            dims = EXCLUDED.dims,
                            vector = EXCLUDED.vector,
                            text_hash = EXCLUDED.text_hash
                        """
                    ),
                    {
                        "id": job["id"],
                        "model": v2_config.CONFIG.embedding_model,
                        "dims": v2_config.CONFIG.dims,
                        "vec": pack_vector(vec),
                        "h": text_hash(txt),
                    },
                )
                embedded += 1
    return embedded


def ensure_search_embedding(
    conn, search: dict, adapter: MatcherAdapter
) -> Optional[np.ndarray]:
    txt = search_embed_text(search)
    if not txt:
        return None
    h = text_hash(txt)
    fk = adapter.search_fk_col
    row = conn.execute(
        text(
            f"SELECT vector, text_hash FROM search_embedding WHERE {fk} = :id"
        ),
        {"id": search["id"]},
    ).mappings().first()
    if row and row["text_hash"] == h:
        return unpack_vector(row["vector"])

    vec = np.asarray(v2_clients.embed_texts([txt])[0], dtype=np.float32)
    packed = pack_vector(vec)
    conn.execute(
        text(
            f"""
            INSERT INTO search_embedding ({fk}, model, dims, vector, text_hash, semantic_cutoff)
            VALUES (:id, :model, :dims, :vec, :h, NULL)
            ON CONFLICT ({fk}) DO UPDATE SET
                model = EXCLUDED.model,
                dims = EXCLUDED.dims,
                vector = EXCLUDED.vector,
                text_hash = EXCLUDED.text_hash,
                semantic_cutoff = NULL
            """
        ),
        {
            "id": search["id"],
            "model": v2_config.CONFIG.embedding_model,
            "dims": v2_config.CONFIG.dims,
            "vec": packed,
            "h": h,
        },
    )
    return unpack_vector(packed)


def score_candidates(
    search: dict,
    candidates: List[dict],
    found_sources: Dict[int, List[str]],
    on_batch: Optional[Callable[[List[dict]], None]] = None,
) -> List[dict]:
    resume = search.get("resume_text") or ""
    if not resume or not candidates:
        return []

    results: List[dict] = []
    pending: List[dict] = []

    def _score_one(job: dict) -> dict:
        score, detail = v2_clients.score_pair(resume, job)
        tier = match_tier(
            (detail or {}).get("probabilities"),
            score,
            job.get("title"),
            search.get("level"),
            search.get("job_title"),
        )
        return {
            "job": {k: v for k, v in job.items() if k != "description"},
            "sources": found_sources.get(job["id"], ["semantic"]),
            "score": score,
            "detail": detail,
            "insert": tier <= 2,
        }

    with ThreadPoolExecutor(max_workers=v2_config.CONFIG.jev_concurrency) as pool:
        it = iter(candidates)
        active = {}

        def _submit() -> bool:
            try:
                job = next(it)
            except StopIteration:
                return False
            active[pool.submit(_score_one, job)] = job
            return True

        for _ in range(v2_config.CONFIG.jev_concurrency):
            if not _submit():
                break

        while active:
            done, _ = wait(active.keys(), return_when=FIRST_COMPLETED)
            for fut in done:
                active.pop(fut)
                res = fut.result()
                results.append(res)
                if on_batch is not None:
                    pending.append(res)
                    if len(pending) >= 5:
                        on_batch(pending)
                        pending = []
                _submit()

    if on_batch is not None and pending:
        on_batch(pending)
    return results


def _candidate_jobs_from_index(
    engine,
    search: dict,
    search_vec: Optional[np.ndarray],
    index: Any,
    backfill: bool,
) -> tuple[List[dict], Dict[int, List[str]]]:
    search_data = helpers.search_to_match_data(search)
    found: Dict[int, List[str]] = {}
    top_k = v2_config.CONFIG.top_k if backfill else 60

    if index is not None and search_vec is not None and hasattr(index, "search"):
        hits = index.search(
            search_vec,
            threshold=v2_config.CONFIG.semantic_threshold,
            top_k=top_k,
        )
        for pid, _sim in hits:
            found.setdefault(int(pid), []).append("semantic")
    elif search_vec is not None:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT e.posting_id, e.vector
                    FROM job_posting_embedding e
                    JOIN job_posting jp ON jp.id = e.posting_id
                    WHERE jp.closed_at IS NULL
                      AND jp.application_provider IN :providers
                    """
                ).bindparams(bindparam("providers", expanding=True)),
                {"providers": list(MATCHER_APPLICATION_PROVIDERS)},
            ).all()
        if rows:
            ids = np.array([r[0] for r in rows], dtype=np.int64)
            mat = np.vstack([unpack_vector(r[1]) for r in rows])
            sims = mat @ search_vec
            order = np.argsort(-sims)[:top_k]
            for pos in order:
                if float(sims[pos]) >= v2_config.CONFIG.semantic_threshold:
                    found.setdefault(int(ids[pos]), []).append("semantic")

    if not found:
        return [], found

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT id, title, description, location, job_level, is_remote,
                       application_url, company_name, application_provider,
                       source, ats_board_token, date_posted
                FROM job_posting
                WHERE id IN :ids
                  AND closed_at IS NULL
                  AND application_provider IN :providers
                """
            ).bindparams(
                bindparam("ids", expanding=True),
                bindparam("providers", expanding=True),
            ),
            {
                "ids": list(found.keys()),
                "providers": list(MATCHER_APPLICATION_PROVIDERS),
            },
        ).mappings()
        jobs = [dict(r) for r in rows]

    filtered: List[dict] = []
    for job in jobs:
        company_l = (job.get("company_name") or "").strip().lower()
        token_l = (job.get("ats_board_token") or "").strip().lower()
        if company_l in AGGREGATOR_COMPANIES or token_l in AGGREGATOR_COMPANIES:
            continue
        if not job_matches_search(job, search_data):
            continue
        filtered.append(job)

    return filtered, found


def match_one(
    engine,
    search: dict,
    backfill: bool = False,
    index: Any = None,
    adapter: Optional[MatcherAdapter] = None,
) -> int:
    adapter = adapter or helpers.get_adapter()
    fk = adapter.search_fk_col

    if not search.get("resume_text"):
        with engine.begin() as conn:
            adapter.on_missing_resume(conn, search)
        return 0

    with engine.begin() as conn:
        search_vec = ensure_search_embedding(conn, search, adapter)

    candidates, found = _candidate_jobs_from_index(
        engine, search, search_vec, index, backfill=backfill
    )

    inserted_total = 0

    def _flush(batch: List[dict]) -> None:
        nonlocal inserted_total
        to_write = [
            MatchResult(
                job_id=item["job"]["id"],
                owner_id=search["owner_id"],
                application_url=item["job"]["application_url"],
                application_provider=item["job"].get("application_provider") or "unknown",
                company_name=item["job"].get("company_name"),
                title=item["job"].get("title"),
                search_id=search["id"],
                ats_board_token=item["job"].get("ats_board_token"),
                match_score=item["score"],
                match_source=item["sources"],
                match_detail=item["detail"],
                search_levels=search.get("level"),
                search_title=search.get("job_title"),
            )
            for item in batch
            if item.get("insert")
        ]
        with engine.begin() as conn:
            if to_write:
                inserted_total += adapter.write_matches(conn, to_write)
            adapter.refresh_match_scores(conn, search, batch)

    try:
        score_candidates(search, candidates, found, on_batch=_flush)
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"INSERT INTO match_run ({fk}, backfill, matches) VALUES (:id, :b, :n)"
                ),
                {"id": search["id"], "b": backfill, "n": inserted_total},
            )
            if backfill:
                conn.execute(
                    text(
                        f"UPDATE {adapter.search_table} "
                        "SET needs_backfill = false, updated_at = CURRENT_TIMESTAMP "
                        "WHERE id = :id AND search_revision = :rev"
                    ),
                    {"id": search["id"], "rev": search.get("search_revision", 0)},
                )
    except Exception as exc:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"INSERT INTO match_run ({fk}, backfill, matches, error) "
                    "VALUES (:id, :b, 0, :e)"
                ),
                {"id": search["id"], "b": backfill, "e": str(exc)[:500]},
            )
        raise

    return inserted_total


def run_once(
    engine,
    search_id: Optional[int] = None,
    index: Any = None,
    adapter: Optional[MatcherAdapter] = None,
) -> Dict[int, int]:
    adapter = adapter or helpers.get_adapter()
    embed_new_postings(engine)

    with engine.connect() as conn:
        searches = adapter.load_searches(conn, search_id=search_id)

    counts: Dict[int, int] = {}
    for search in searches:
        counts[search["id"]] = match_one(
            engine,
            search,
            backfill=bool(search.get("needs_backfill")),
            index=index,
            adapter=adapter,
        )
    adapter.on_matches_written(search_id=search_id)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one semantic matching pass")
    parser.add_argument("--profile-id", type=int, default=None)
    args = parser.parse_args()
    counts = run_once(helpers.engine, search_id=args.profile_id)
    logger.info("Match run complete: %s", json.dumps(counts))


if __name__ == "__main__":
    main()
