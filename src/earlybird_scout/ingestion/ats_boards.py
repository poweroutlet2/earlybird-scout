"""
ATS job board poller.

Polls each active ats_company's public board API (Greenhouse, Lever, Ashby),
maps responses into job_posting rows deduped on the canonical key
(ats_provider, ats_job_id), and marks jobs that vanished from a board as
closed (closed_at). SERP scraping's role shifts to discovering boards; this
module is the primary structured ingestion path.
"""

import argparse
import hashlib
import heapq
import json
import os
import queue as queue_mod
import random
import threading
import time
from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from itertools import zip_longest
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import quote
from zoneinfo import ZoneInfo

from earlybird_scout.common.company import normalize_company
from earlybird_scout.ingestion.company_names import resolve_company_name
import requests
from requests.adapters import HTTPAdapter
from dateutil import parser as date_parser
from sqlalchemy import bindparam, text
from sqlalchemy.orm import sessionmaker
from urllib3.util import Retry

from earlybird_scout.common.db import is_sqlite, url_hash, utcnow

from earlybird_scout.ingestion import config
from earlybird_scout.ingestion.salary import annualize, extract_annualized_usd, to_plain_text
from earlybird_scout.ingestion.utils import (
    RETRYABLE_STATUS_CODES,
    detect_is_remote,
    is_blacklisted_company,
    normalize_title,
)
from earlybird_scout.common.config import get_session
from earlybird_scout.common.logging import get_logger

logger = get_logger(name="ingestion-ats-boards")

ATS_BOARD_CONCURRENCY = int(os.getenv("ATS_BOARD_CONCURRENCY", "12"))
ATS_PROVIDER_CONCURRENCY = int(os.getenv("ATS_PROVIDER_CONCURRENCY", "6"))
ATS_BOARD_TIMEOUT_SECONDS = int(os.getenv("ATS_BOARD_TIMEOUT_SECONDS", "30"))
ATS_BOARD_FETCH_RETRIES = int(os.getenv("ATS_BOARD_FETCH_RETRIES", "3"))
ATS_BOARD_MAX_RETRY_AFTER_SECONDS = int(os.getenv("ATS_BOARD_MAX_RETRY_AFTER_SECONDS", "60"))
ATS_COMPANY_MAX_FAILURES = int(os.getenv("ATS_COMPANY_MAX_FAILURES", "5"))
ATS_POLL_BUDGET_SECONDS = int(os.getenv("ATS_POLL_BUDGET_SECONDS", "3000"))
ATS_POLL_CLAIM_BATCH = int(os.getenv("ATS_POLL_CLAIM_BATCH", "150"))
ATS_DB_WRITERS = int(os.getenv("ATS_DB_WRITERS", "4"))
ATS_CLAIM_LEASE_SECONDS = int(os.getenv("ATS_CLAIM_LEASE_SECONDS", "600"))
OVERDUE_ALERT_SECONDS = 6 * config.HOUR
UNCHANGED_FLUSH_SIZE = 200
REQUEST_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json",
}


class Outcome(Enum):
    OK = "ok"
    UNCHANGED_304 = "unchanged_304"
    UNCHANGED_FINGERPRINT = "unchanged_fingerprint"
    INVALID = "invalid"
    FAILED = "failed"


@dataclass(frozen=True)
class PollState:
    """Validators stored from the previous successful poll."""

    fingerprint: Optional[str] = None
    etag: Optional[str] = None


@dataclass(frozen=True)
class Company:
    id: int
    provider: str
    board_token: str
    company_name: Optional[str] = None
    state: PollState = PollState()
    unchanged_streak: int = 0
    consecutive_failures: int = 0


@dataclass
class BoardFetchResult:
    provider: str
    board_token: str
    outcome: Outcome = Outcome.FAILED
    jobs: List[Dict[str, Any]] = field(default_factory=list)
    fetched: int = 0
    mapped: List["MappedJob"] = field(default_factory=list)
    fingerprint: Optional[str] = None
    etag: Optional[str] = None
    resolved_name: Optional[str] = None
    resolved_method: Optional[str] = None
    bytes_downloaded: int = 0
    throttled: int = 0
    timings: Dict[str, float] = field(default_factory=lambda: defaultdict(float))

    @property
    def ok(self) -> bool:
        return self.outcome not in (Outcome.INVALID, Outcome.FAILED)

    @property
    def unchanged(self) -> bool:
        return self.outcome in (Outcome.UNCHANGED_304, Outcome.UNCHANGED_FINGERPRINT)


@contextmanager
def stage_timer(result: BoardFetchResult, stage: str):
    started = time.perf_counter()
    try:
        yield
    finally:
        result.timings[stage] += time.perf_counter() - started


@dataclass
class MappedJob:
    ats_provider: str
    ats_board_token: str
    ats_job_id: str
    title: str
    application_url: str
    application_provider: str
    is_remote: bool
    company_name: Optional[str] = None
    location: Optional[str] = None
    description: Optional[str] = None
    date_posted: Optional[datetime] = None
    salary_low: Optional[int] = None
    salary_high: Optional[int] = None


def _naive_utc(dt: Optional[datetime]) -> Optional[datetime]:
    # job_posting.date_posted is a timestamp (no tz); normalize aware datetimes.
    if dt is not None and dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def map_greenhouse_job(
    job: Dict[str, Any], board_token: str, company_name: Optional[str]
) -> MappedJob:
    job_id = str(job["id"])
    location = (job.get("location") or {}).get("name")
    title = job.get("title") or ""
    description = to_plain_text(job.get("content"))
    # Greenhouse's board API never returns compensation; parse the description.
    salary_low, salary_high = extract_annualized_usd(description)
    return MappedJob(
        ats_provider="greenhouse",
        ats_board_token=board_token,
        ats_job_id=job_id,
        title=title,
        company_name=job.get("company_name") or company_name,
        location=location,
        description=description,
        date_posted=_naive_utc(
            date_parser.parse(job["first_published"])
            if job.get("first_published")
            else None
        ),
        salary_low=salary_low,
        salary_high=salary_high,
        is_remote=detect_is_remote(
            location=location, title=title, description=description
        ),
        application_url=f"https://boards.greenhouse.io/{quote(board_token, safe='')}/jobs/{job_id}",
        application_provider="greenhouse",
    )


def _map_lever_salary(job: Dict[str, Any]) -> Tuple[Optional[int], Optional[int]]:
    for source in (job.get("salaryRange"), job.get("salary")):
        if not source:
            continue
        low = source.get("minRate", source.get("minimum"))
        high = source.get("maxRate", source.get("maximum"))
        if low or high:
            return annualize(
                low or None, high or None,
                source.get("rateInterval") or source.get("interval"),
            )
    return None, None


def map_lever_job(
    job: Dict[str, Any], board_token: str, company_name: Optional[str]
) -> MappedJob:
    title = job.get("text") or ""
    categories = job.get("categories") or {}
    location = categories.get("location")
    workplace = job.get("workplaceType")
    description = job.get("descriptionPlain") or to_plain_text(job.get("description"))
    salary_low, salary_high = _map_lever_salary(job)
    if salary_low is None and salary_high is None:
        salary_low, salary_high = extract_annualized_usd(description)
    created_at = job.get("createdAt")
    return MappedJob(
        ats_provider="lever",
        ats_board_token=board_token,
        ats_job_id=job["id"],
        title=title,
        company_name=company_name,
        location=location,
        description=description,
        date_posted=_naive_utc(
            datetime.fromtimestamp(created_at / 1000, tz=timezone.utc)
            if created_at
            else None
        ),
        salary_low=salary_low,
        salary_high=salary_high,
        is_remote=detect_is_remote(
            location=location,
            title=title,
            description=description,
            workplace_type=workplace,
        ),
        application_url=job.get("hostedUrl")
        or f"https://jobs.lever.co/{quote(board_token, safe='')}/{job['id']}",
        application_provider="lever",
    )


def _map_ashby_salary(job: Dict[str, Any]) -> Tuple[Optional[int], Optional[int]]:
    components = (job.get("compensation") or {}).get("summaryComponents") or []
    salary_components = [
        c for c in components if c.get("compensationType") == "Salary"
    ] or [c for c in components if c.get("minValue") or c.get("maxValue")]
    if not salary_components:
        return None, None
    component = salary_components[0]
    try:
        return annualize(
            component.get("minValue") or None,
            component.get("maxValue") or None,
            component.get("interval"),
        )
    except KeyError:
        # One-time ("1 time") or unknown intervals can't be annualized.
        return None, None


def map_ashby_job(
    job: Dict[str, Any], board_token: str, company_name: Optional[str]
) -> MappedJob:
    title = job.get("title") or ""
    location = job.get("location")
    workplace = job.get("workplaceType")
    description = job.get("descriptionPlain") or to_plain_text(
        job.get("descriptionHtml")
    )
    salary_low, salary_high = _map_ashby_salary(job)
    if salary_low is None and salary_high is None:
        salary_low, salary_high = extract_annualized_usd(description)
    return MappedJob(
        ats_provider="ashby",
        ats_board_token=board_token,
        ats_job_id=job["id"],
        title=title,
        company_name=company_name,
        location=location,
        description=description,
        date_posted=_naive_utc(
            date_parser.parse(job["publishedAt"]) if job.get("publishedAt") else None
        ),
        salary_low=salary_low,
        salary_high=salary_high,
        is_remote=detect_is_remote(
            location=location,
            title=title,
            description=description,
            workplace_type=workplace,
            structured_is_remote=job.get("isRemote")
            if isinstance(job.get("isRemote"), bool)
            else None,
        ),
        application_url=job.get("jobUrl")
        or f"https://jobs.ashbyhq.com/{quote(board_token, safe='')}/{job['id']}",
        application_provider="ashby",
    )


def _extract_jobs(payload: Any) -> Optional[List[Dict[str, Any]]]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict) and isinstance(payload.get("jobs"), list):
        return payload["jobs"]
    return None


def _digest(value: Any) -> str:
    body = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(body.encode()).hexdigest()


def _greenhouse_fingerprint(jobs: List[Dict[str, Any]]) -> str:
    """Greenhouse exposes updated_at, so the content-free listing suffices."""
    return _digest(sorted((str(j.get("id")), str(j.get("updated_at"))) for j in jobs))


def _full_payload_fingerprint(jobs: List[Dict[str, Any]]) -> str:
    """Lever and Ashby have no edit timestamp, so any change to a job counts."""
    return _digest(sorted(jobs, key=lambda j: str(j.get("id"))))


def _lever_is_invalid(payload: Any) -> bool:
    # Unknown boards return {"ok": false, ...} even when the status isn't a 404.
    return isinstance(payload, dict) and payload.get("ok") is False


@dataclass(frozen=True)
class ProviderConfig:
    url: str
    mapper: Callable[..., "MappedJob"]
    fingerprint: Callable[[List[Dict[str, Any]]], str]
    list_url: Optional[str] = None  # cheap content-free listing used to detect changes
    is_invalid_payload: Optional[Callable[[Any], bool]] = None


PROVIDERS: Dict[str, ProviderConfig] = {
    "greenhouse": ProviderConfig(
        url="https://boards-api.greenhouse.io/v1/boards/{token}/jobs?content=true",
        list_url="https://boards-api.greenhouse.io/v1/boards/{token}/jobs",
        mapper=map_greenhouse_job,
        fingerprint=_greenhouse_fingerprint,
    ),
    "lever": ProviderConfig(
        url="https://api.lever.co/v0/postings/{token}?mode=json",
        mapper=map_lever_job,
        fingerprint=_full_payload_fingerprint,
        is_invalid_payload=_lever_is_invalid,
    ),
    "ashby": ProviderConfig(
        url="https://api.ashbyhq.com/posting-api/job-board/{token}?includeCompensation=true",
        mapper=map_ashby_job,
        fingerprint=_full_payload_fingerprint,
    ),
}


class _CappedRetry(Retry):
    def get_retry_after(self, response):
        delay = super().get_retry_after(response)
        return None if delay is None else min(delay, ATS_BOARD_MAX_RETRY_AFTER_SECONDS)


def _build_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(REQUEST_HEADERS)
    retry = _CappedRetry(
        total=ATS_BOARD_FETCH_RETRIES,
        status_forcelist=RETRYABLE_STATUS_CODES,
        allowed_methods=frozenset({"GET"}),
        backoff_factor=1,
        backoff_jitter=0.5,
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        pool_connections=len(PROVIDERS),
        pool_maxsize=ATS_PROVIDER_CONCURRENCY,
        max_retries=retry,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


class _RateLimiter:
    """Reserve request starts in order without holding the lock while sleeping."""

    def __init__(self, rps: float, clock=time.monotonic, sleep=time.sleep):
        self.rps = rps
        self._interval = 1 / rps if rps > 0 else 0
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._next_start = 0.0

    def acquire(self) -> None:
        if not self._interval:
            return
        with self._lock:
            now = self._clock()
            start = max(now, self._next_start)
            self._next_start = start + self._interval
        delay = start - now
        if delay > 0:
            self._sleep(delay)


def _build_rate_limiters():
    defaults = {"greenhouse": 2, "ashby": 2, "lever": 1}
    return {
        provider: _RateLimiter(float(os.getenv(
            f"ATS_{provider.upper()}_MAX_RPS", str(defaults[provider])
        )))
        for provider in PROVIDERS
    }


# Per-host concurrency is capped by the semaphores, so the pool never needs
# more than that many connections per host.
_SESSION = _build_session()
_provider_slots = {
    provider: threading.BoundedSemaphore(ATS_PROVIDER_CONCURRENCY)
    for provider in PROVIDERS
}

_provider_rate_limiters = _build_rate_limiters()


def _request_json(
    provider: str,
    url: str,
    result: BoardFetchResult,
    etag: Optional[str] = None,
) -> Tuple[Any, Optional[str]]:
    """
    One GET (transient failures are retried by the session's adapter). Sets
    result.outcome to OK with the parsed payload and its ETag, or to
    UNCHANGED_304 / INVALID / FAILED with (None, None).
    """
    result.outcome = Outcome.FAILED
    headers = {"If-None-Match": etag} if etag else None
    try:
        with _provider_slots[provider]:
            _provider_rate_limiters[provider].acquire()
            response = _SESSION.get(
                url, timeout=ATS_BOARD_TIMEOUT_SECONDS, headers=headers
            )
    except requests.RequestException as e:
        logger.warning(f"Error fetching board {url}: {e}")
        return None, None

    status = response.status_code
    history = getattr(response.raw.retries, "history", ())
    result.throttled += sum(1 for h in history if h.status == 429) + (status == 429)
    if status == 304:
        result.outcome = Outcome.UNCHANGED_304
        return None, None
    if status == 404:
        result.outcome = Outcome.INVALID
        return None, None
    if status >= 400:
        logger.warning(f"Error fetching board {url}: HTTP {status}")
        return None, None
    if status == 200:
        result.bytes_downloaded += len(response.content)
    try:
        payload = response.json()
    except ValueError as e:
        logger.error(f"Error parsing board response from {url}: {e}")
        return None, None
    if (check := PROVIDERS[provider].is_invalid_payload) and check(payload):
        result.outcome = Outcome.INVALID
        return None, None
    result.outcome = Outcome.OK
    return payload, response.headers.get("ETag")


def compute_fingerprint(provider: str, jobs: List[Dict[str, Any]]) -> str:
    return PROVIDERS[provider].fingerprint(jobs)


def fetch_board_jobs(
    provider: str, board_token: str, state: PollState = PollState()
) -> BoardFetchResult:
    """
    Fetch a company's board and decide whether it changed. A 304 against the
    stored ETag, or a fingerprint equal to the stored one, marks the result
    unchanged. Where a provider has a cheap listing URL (Greenhouse), the
    listing is polled first and the full payload fetched only on change; the
    stored ETag always belongs to the listing URL in that case. Boards with no
    stored fingerprint go straight to the full payload.
    """
    result = BoardFetchResult(provider=provider, board_token=board_token)
    with stage_timer(result, "fetch"):
        _poll_board(provider, board_token, state, result)
    return result


def _poll_board(
    provider: str, board_token: str, state: PollState, result: BoardFetchResult
) -> None:
    config = PROVIDERS[provider]
    token = quote(board_token, safe="")
    has_state = bool(state.fingerprint)
    list_first = config.list_url is not None and has_state
    url = (config.list_url if list_first else config.url).format(token=token)
    sent_etag = state.etag if has_state else None
    payload, etag = _request_json(provider, url, result, sent_etag)
    if result.outcome is Outcome.UNCHANGED_304:
        result.fingerprint, result.etag = state.fingerprint, state.etag
    if result.outcome is not Outcome.OK:
        return

    jobs = _extract_jobs(payload)
    if jobs is None:
        logger.error(f"Unexpected payload shape from {url}")
        result.outcome = Outcome.FAILED
        return
    result.fetched = len(jobs)
    result.fingerprint = config.fingerprint(jobs)
    result.etag = etag if (list_first or config.list_url is None) else None
    if has_state and result.fingerprint == state.fingerprint:
        result.outcome = Outcome.UNCHANGED_FINGERPRINT
        return

    if list_first:
        payload, _ = _request_json(provider, config.url.format(token=token), result)
        if result.outcome is not Outcome.OK:
            return
        jobs = _extract_jobs(payload)
        if jobs is None:
            result.outcome = Outcome.FAILED
            return
        result.fetched = len(jobs)

    result.jobs = jobs


# A row holding the job's URL but a missing or wrong ATS job id adopts the
# correct key so the upsert refreshes it instead of hitting the URL unique
# index. Ashby board tokens are UUIDs, so the legacy backfill regex sometimes
# stored the board token as the job id.
_ADOPT_LEGACY_SQL = text(
    """
    UPDATE job_posting jp SET
        ats_provider = :ats_provider,
        ats_board_token = COALESCE(jp.ats_board_token, :ats_board_token),
        ats_job_id = v.ats_job_id
    FROM unnest(CAST(:application_urls AS text[]), CAST(:ats_job_ids AS text[]))
        AS v(application_url, ats_job_id)
    WHERE jp.application_url_hash = digest(v.application_url, 'sha256')
        AND jp.ats_job_id IS DISTINCT FROM v.ats_job_id
        AND (jp.ats_provider IS NULL OR jp.ats_provider = :ats_provider)
        AND NOT EXISTS (
            SELECT 1 FROM job_posting c
            WHERE c.ats_provider = :ats_provider AND c.ats_job_id = v.ats_job_id
        )
"""
)

_UPSERT_JOBS_SQL = text(
    """
    INSERT INTO job_posting (
        title, normalized_title, company_name, location, is_remote,
        salary_low, salary_high, application_provider, application_url,
        description, date_posted, source,
        ats_provider, ats_board_token, ats_job_id, content_hash
    )
    SELECT
        v.title, v.normalized_title, v.company_name, v.location, v.is_remote,
        v.salary_low, v.salary_high, :ats_provider, v.application_url,
        v.description, v.date_posted, 'ats_board',
        :ats_provider, :ats_board_token, v.ats_job_id, v.content_hash
    FROM unnest(
        CAST(:titles AS text[]), CAST(:normalized_titles AS text[]),
        CAST(:company_names AS text[]), CAST(:locations AS text[]),
        CAST(:is_remotes AS boolean[]), CAST(:salary_lows AS integer[]),
        CAST(:salary_highs AS integer[]), CAST(:application_urls AS text[]),
        CAST(:descriptions AS text[]), CAST(:dates_posted AS timestamp[]),
        CAST(:ats_job_ids AS text[]), CAST(:content_hashes AS text[])
    ) AS v(
        title, normalized_title, company_name, location, is_remote,
        salary_low, salary_high, application_url,
        description, date_posted, ats_job_id, content_hash
    )
    WHERE true
    ON CONFLICT (ats_provider, ats_job_id) WHERE ats_job_id IS NOT NULL DO UPDATE SET
        closed_at = NULL,
        ats_board_token = COALESCE(job_posting.ats_board_token, EXCLUDED.ats_board_token),
        title = EXCLUDED.title,
        normalized_title = EXCLUDED.normalized_title,
        company_name = COALESCE(EXCLUDED.company_name, job_posting.company_name),
        location = COALESCE(EXCLUDED.location, job_posting.location),
        is_remote = EXCLUDED.is_remote,
        description = COALESCE(EXCLUDED.description, job_posting.description),
        date_posted = COALESCE(EXCLUDED.date_posted, job_posting.date_posted),
        salary_low = COALESCE(EXCLUDED.salary_low, job_posting.salary_low),
        salary_high = COALESCE(EXCLUDED.salary_high, job_posting.salary_high),
        application_provider = EXCLUDED.application_provider,
        content_hash = EXCLUDED.content_hash,
        updated_at = CURRENT_TIMESTAMP
    WHERE job_posting.closed_at IS NOT NULL
        OR job_posting.ats_board_token IS NULL
        OR job_posting.content_hash IS DISTINCT FROM EXCLUDED.content_hash
        OR (
            job_posting.title, job_posting.normalized_title,
            job_posting.company_name, job_posting.location,
            job_posting.is_remote, job_posting.description,
            job_posting.date_posted, job_posting.salary_low,
            job_posting.salary_high, job_posting.application_provider
        ) IS DISTINCT FROM (
            EXCLUDED.title, EXCLUDED.normalized_title,
            COALESCE(EXCLUDED.company_name, job_posting.company_name),
            COALESCE(EXCLUDED.location, job_posting.location),
            EXCLUDED.is_remote,
            COALESCE(EXCLUDED.description, job_posting.description),
            COALESCE(EXCLUDED.date_posted, job_posting.date_posted),
            COALESCE(EXCLUDED.salary_low, job_posting.salary_low),
            COALESCE(EXCLUDED.salary_high, job_posting.salary_high),
            EXCLUDED.application_provider
        )
    RETURNING (xmax = 0) AS inserted
"""
)


def _dedupe_jobs(jobs: List[MappedJob]) -> List[MappedJob]:
    """Drop repeats by job id and URL; either would abort the batched upsert."""
    seen_ids: Set[str] = set()
    seen_urls: Set[str] = set()
    unique = []
    for job in jobs:
        if job.ats_job_id in seen_ids or job.application_url in seen_urls:
            continue
        seen_ids.add(job.ats_job_id)
        seen_urls.add(job.application_url)
        unique.append(job)
    return unique


def content_hash(job: MappedJob) -> str:
    """Hash of the fields the upsert compares; equal hash means nothing to write."""
    fields = (
        job.title,
        normalize_title(job.title),
        job.company_name,
        job.location,
        job.is_remote,
        job.description,
        job.date_posted.isoformat() if job.date_posted else None,
        job.salary_low,
        job.salary_high,
        job.application_provider,
    )
    return hashlib.sha256(json.dumps(fields).encode()).hexdigest()


_STORED_HASHES_SQL = text(
    """
    SELECT ats_job_id, content_hash FROM job_posting
    WHERE ats_provider = :ats_provider
        AND ats_board_token = :ats_board_token
        AND ats_job_id = ANY(CAST(:ats_job_ids AS text[]))
        AND closed_at IS NULL
        AND content_hash IS NOT NULL
"""
)


def upsert_board_jobs(
    session, provider: str, board_token: str, jobs: List[MappedJob]
) -> Tuple[int, int]:
    """
    Batch-upsert one company's jobs keyed on the canonical (ats_provider,
    ats_job_id) and return (rows inserted or changed, rows newly inserted).

    Only jobs that are new, closed, or whose content_hash differs from the
    stored one are sent; legacy rows without a hash are sent once to get one.
    Matching rows are refreshed and reopened (closed_at=NULL). Rows holding
    the same application URL with a missing or wrong ATS key first adopt the
    right key so the job is refreshed in place instead of duplicated. Jobs
    without a first-publish date are skipped (they could never match).
    """
    jobs = [j for j in _dedupe_jobs(jobs) if j.date_posted]
    if not jobs:
        return 0, 0
    if is_sqlite(session):
        return _upsert_board_jobs_sqlite(session, provider, board_token, jobs)
    stored = dict(
        session.execute(
            _STORED_HASHES_SQL,
            {
                "ats_provider": provider,
                "ats_board_token": board_token,
                "ats_job_ids": [j.ats_job_id for j in jobs],
            },
        ).all()
    )
    hashes = {j.ats_job_id: content_hash(j) for j in jobs}
    jobs = [j for j in jobs if stored.get(j.ats_job_id) != hashes[j.ats_job_id]]
    if not jobs:
        return 0, 0
    params = {
        "ats_provider": provider,
        "ats_board_token": board_token,
        "titles": [j.title for j in jobs],
        "normalized_titles": [normalize_title(j.title) for j in jobs],
        "company_names": [normalize_company(j.company_name) for j in jobs],
        "locations": [j.location for j in jobs],
        "is_remotes": [j.is_remote for j in jobs],
        "salary_lows": [j.salary_low for j in jobs],
        "salary_highs": [j.salary_high for j in jobs],
        "application_urls": [j.application_url for j in jobs],
        "descriptions": [j.description for j in jobs],
        "dates_posted": [j.date_posted for j in jobs],
        "ats_job_ids": [j.ats_job_id for j in jobs],
        "content_hashes": [hashes[j.ats_job_id] for j in jobs],
    }
    session.execute(
        _ADOPT_LEGACY_SQL,
        {
            key: params[key]
            for key in ("ats_provider", "ats_board_token", "application_urls", "ats_job_ids")
        },
    )
    rows = session.execute(_UPSERT_JOBS_SQL, params).fetchall()
    return len(rows), sum(1 for row in rows if row[0])


def _upsert_board_jobs_sqlite(
    session, provider: str, board_token: str, jobs: List[MappedJob]
) -> Tuple[int, int]:
    job_ids = [j.ats_job_id for j in jobs]
    stored_stmt = text(
        """
        SELECT ats_job_id, content_hash FROM job_posting
        WHERE ats_provider = :ats_provider
            AND ats_board_token = :ats_board_token
            AND ats_job_id IN :ats_job_ids
            AND closed_at IS NULL
            AND content_hash IS NOT NULL
        """
    ).bindparams(bindparam("ats_job_ids", expanding=True))
    stored = dict(
        session.execute(
            stored_stmt,
            {
                "ats_provider": provider,
                "ats_board_token": board_token,
                "ats_job_ids": job_ids,
            },
        ).all()
    )
    hashes = {j.ats_job_id: content_hash(j) for j in jobs}
    jobs = [j for j in jobs if stored.get(j.ats_job_id) != hashes[j.ats_job_id]]
    if not jobs:
        return 0, 0

    existing_ids = set(
        session.execute(
            text(
                """
                SELECT ats_job_id FROM job_posting
                WHERE ats_provider = :ats_provider AND ats_job_id IN :ats_job_ids
                """
            ).bindparams(bindparam("ats_job_ids", expanding=True)),
            {"ats_provider": provider, "ats_job_ids": [j.ats_job_id for j in jobs]},
        ).scalars()
    )

    adopt_sql = text(
        """
        UPDATE job_posting SET
            ats_provider = :ats_provider,
            ats_board_token = COALESCE(ats_board_token, :ats_board_token),
            ats_job_id = :ats_job_id
        WHERE application_url_hash = :url_hash
            AND (ats_job_id IS NULL OR ats_job_id != :ats_job_id)
            AND (ats_provider IS NULL OR ats_provider = :ats_provider)
            AND NOT EXISTS (
                SELECT 1 FROM job_posting c
                WHERE c.ats_provider = :ats_provider AND c.ats_job_id = :ats_job_id
            )
        """
    )
    upsert_sql = text(
        """
        INSERT INTO job_posting (
            title, normalized_title, company_name, location, is_remote,
            salary_low, salary_high, application_provider, application_url,
            application_url_hash, description, date_posted, source,
            ats_provider, ats_board_token, ats_job_id, content_hash
        )
        VALUES (
            :title, :normalized_title, :company_name, :location, :is_remote,
            :salary_low, :salary_high, :ats_provider, :application_url,
            :application_url_hash, :description, :date_posted, 'ats_board',
            :ats_provider, :ats_board_token, :ats_job_id, :content_hash
        )
        ON CONFLICT (ats_provider, ats_job_id) WHERE ats_job_id IS NOT NULL DO UPDATE SET
            closed_at = NULL,
            ats_board_token = COALESCE(job_posting.ats_board_token, EXCLUDED.ats_board_token),
            title = EXCLUDED.title,
            normalized_title = EXCLUDED.normalized_title,
            company_name = COALESCE(EXCLUDED.company_name, job_posting.company_name),
            location = COALESCE(EXCLUDED.location, job_posting.location),
            is_remote = EXCLUDED.is_remote,
            description = COALESCE(EXCLUDED.description, job_posting.description),
            date_posted = COALESCE(EXCLUDED.date_posted, job_posting.date_posted),
            salary_low = COALESCE(EXCLUDED.salary_low, job_posting.salary_low),
            salary_high = COALESCE(EXCLUDED.salary_high, job_posting.salary_high),
            application_provider = EXCLUDED.application_provider,
            content_hash = EXCLUDED.content_hash,
            updated_at = CURRENT_TIMESTAMP
        """
    )

    upserted = 0
    inserted = 0
    for j in jobs:
        u_hash = url_hash(j.application_url)
        adopted = session.execute(
            adopt_sql,
            {
                "ats_provider": provider,
                "ats_board_token": board_token,
                "ats_job_id": j.ats_job_id,
                "url_hash": u_hash,
            },
        ).rowcount
        if adopted:
            existing_ids.add(j.ats_job_id)
        session.execute(
            upsert_sql,
            {
                "title": j.title,
                "normalized_title": normalize_title(j.title),
                "company_name": normalize_company(j.company_name),
                "location": j.location,
                "is_remote": j.is_remote,
                "salary_low": j.salary_low,
                "salary_high": j.salary_high,
                "ats_provider": provider,
                "ats_board_token": board_token,
                "application_url": j.application_url,
                "application_url_hash": u_hash,
                "description": j.description,
                "date_posted": j.date_posted,
                "ats_job_id": j.ats_job_id,
                "content_hash": hashes[j.ats_job_id],
            },
        )
        upserted += 1
        if j.ats_job_id not in existing_ids:
            inserted += 1
            existing_ids.add(j.ats_job_id)
    return upserted, inserted


_CLOSE_VANISHED_SQL = text(
    """
    UPDATE job_posting SET closed_at = :now, updated_at = CURRENT_TIMESTAMP
    WHERE ats_provider = :provider
        AND ats_board_token = :board_token
        AND closed_at IS NULL
        AND NOT (ats_job_id = ANY(CAST(:seen AS text[])))
"""
)


def close_vanished_jobs(
    session, provider: str, board_token: str, seen_job_ids: Set[str], now: datetime
) -> int:
    """
    Close still-open jobs for this company that vanished from its board.
    Reappearing jobs are reopened by the upsert clearing closed_at.
    """
    if is_sqlite(session):
        if not seen_job_ids:
            return session.execute(
                text(
                    """
                    UPDATE job_posting SET closed_at = :now, updated_at = CURRENT_TIMESTAMP
                    WHERE ats_provider = :provider
                        AND ats_board_token = :board_token
                        AND closed_at IS NULL
                    """
                ),
                {"now": now, "provider": provider, "board_token": board_token},
            ).rowcount
        return session.execute(
            text(
                """
                UPDATE job_posting SET closed_at = :now, updated_at = CURRENT_TIMESTAMP
                WHERE ats_provider = :provider
                    AND ats_board_token = :board_token
                    AND closed_at IS NULL
                    AND ats_job_id NOT IN :seen
                """
            ).bindparams(bindparam("seen", expanding=True)),
            {
                "now": now,
                "provider": provider,
                "board_token": board_token,
                "seen": sorted(seen_job_ids),
            },
        ).rowcount
    return session.execute(
        _CLOSE_VANISHED_SQL,
        {
            "now": now,
            "provider": provider,
            "board_token": board_token,
            "seen": sorted(seen_job_ids),
        },
    ).rowcount



def _poll_backoff(
    outcome: Outcome,
    unchanged_streak: int = 0,
    consecutive_failures: int = 0,
    rng: Callable[[], float] = random.random,
) -> Tuple[timedelta, int]:
    """
    Delay until the board's next poll and its new unchanged_streak, with +-10%
    jitter. consecutive_failures is the count before this outcome.
    """
    streak = unchanged_streak
    if outcome is Outcome.OK:
        seconds, streak = config.CHANGED_BOARD_INTERVAL, 0
    elif outcome in (Outcome.UNCHANGED_304, Outcome.UNCHANGED_FINGERPRINT):
        streak += 1
        seconds = min(
            config.UNCHANGED_BASE_INTERVAL * 2 ** min(streak - 1, 16),
            config.UNCHANGED_MAX_INTERVAL,
        )
    elif outcome is Outcome.INVALID:
        seconds = config.INVALID_BOARD_INTERVAL
    else:
        seconds = min(
            config.FAILURE_BASE_INTERVAL * 2 ** min(consecutive_failures, 16),
            config.FAILURE_MAX_INTERVAL,
        )
    jitter = 1 + config.POLL_JITTER * (2 * rng() - 1)
    return timedelta(seconds=seconds * jitter), streak


def next_poll_schedule(
    outcome: Outcome,
    unchanged_streak: int = 0,
    consecutive_failures: int = 0,
    rng: Callable[[], float] = random.random,
    now: datetime | None = None,
) -> Tuple[timedelta, int]:
    """Jittered backoff, bounded by business hours and the next morning window."""
    delay, streak = _poll_backoff(outcome, unchanged_streak, consecutive_failures, rng)
    if outcome not in (Outcome.UNCHANGED_304, Outcome.UNCHANGED_FINGERPRINT):
        return delay, streak

    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    local = now.astimezone(ZoneInfo(config.BUSINESS_TZ))
    if (
        local.weekday() < 5
        and config.BUSINESS_START_HOUR <= local.hour < config.BUSINESS_END_HOUR
    ):
        # Randomize the cap so boards polled together don't come due together again.
        cap = config.BUSINESS_UNCHANGED_MIN_INTERVAL + rng() * (
            config.BUSINESS_UNCHANGED_MAX_INTERVAL - config.BUSINESS_UNCHANGED_MIN_INTERVAL
        )
        delay = min(delay, timedelta(seconds=cap))

    window = local.replace(hour=config.BUSINESS_START_HOUR, minute=0, second=0, microsecond=0)
    if window <= local:
        window += timedelta(days=1)
    while window.weekday() >= 5:
        window += timedelta(days=1)
    window = window.astimezone(timezone.utc)
    if now + delay > window + timedelta(seconds=config.BUSINESS_MORNING_SPREAD):
        delay = window + timedelta(seconds=rng() * config.BUSINESS_MORNING_SPREAD) - now
    return delay, streak


class UnchangedBatch:
    """Defers poll-schedule updates for unchanged boards into bulk writes."""

    def __init__(self, size: int = UNCHANGED_FLUSH_SIZE):
        self.size = size
        self.rows: List[Tuple[int, float, int]] = []
        self._lock = threading.Lock()

    def add(self, session, company_id: int, delay: timedelta, streak: int) -> None:
        with self._lock:
            self.rows.append((company_id, delay.total_seconds(), streak))
            full = len(self.rows) >= self.size
        if full:
            self.flush(session)

    def flush(self, session) -> None:
        with self._lock:
            rows, self.rows = self.rows, []
        if not rows:
            return
        ids, delays, streaks = (list(col) for col in zip(*rows))
        try:
            if is_sqlite(session):
                now = utcnow()
                for cid, delay, streak in rows:
                    session.execute(
                        text(
                            """
                            UPDATE ats_company
                            SET last_polled_at = :now, last_success_at = :now,
                                consecutive_failures = 0, claimed_until = NULL,
                                unchanged_streak = :streak,
                                next_poll_at = :next_poll_at
                            WHERE id = :id
                            """
                        ),
                        {
                            "id": cid,
                            "now": now,
                            "streak": streak,
                            "next_poll_at": now + timedelta(seconds=delay),
                        },
                    )
            else:
                session.execute(
                    text(
                        """
                        UPDATE ats_company c
                        SET last_polled_at = now(), last_success_at = now(),
                            consecutive_failures = 0, claimed_until = NULL,
                            unchanged_streak = v.streak,
                            next_poll_at = now() + v.delay * interval '1 second'
                        FROM unnest(
                            CAST(:ids AS integer[]), CAST(:delays AS double precision[]),
                            CAST(:streaks AS integer[])
                        ) AS v(id, delay, streak)
                        WHERE c.id = v.id
                        """
                    ),
                    {"ids": ids, "delays": delays, "streaks": streaks},
                )
            session.commit()
        except Exception:
            session.rollback()
            with self._lock:
                self.rows = rows + self.rows
            raise


def _record_poll_outcome(
    session,
    company_id: int,
    result: BoardFetchResult,
    state: PollState,
    now: datetime,
    schedule: Tuple[timedelta, int],
    company_name: Optional[str] = None,
    store_validators: bool = False,
) -> None:
    delay, streak = schedule
    schedule_params = {"next_poll_at": now + delay, "streak": streak}
    if not result.ok:
        session.execute(
            text(
                """
                UPDATE ats_company
                SET last_polled_at = :now,
                    consecutive_failures = consecutive_failures + 1,
                    active = CASE
                        WHEN consecutive_failures + 1 >= :max_failures THEN false
                        ELSE active
                    END,
                    claimed_until = NULL, next_poll_at = :next_poll_at,
                    unchanged_streak = :streak
                WHERE id = :id
                """
            ),
            {
                "now": now, "id": company_id,
                "max_failures": ATS_COMPANY_MAX_FAILURES, **schedule_params,
            },
        )
        return

    validators_changed = store_validators and (
        result.fingerprint != state.fingerprint or result.etag != state.etag
    )
    session.execute(
        text(
            f"""
            UPDATE ats_company
            SET last_polled_at = :now, last_success_at = :now,
                consecutive_failures = 0,
                claimed_until = NULL, next_poll_at = :next_poll_at,
                unchanged_streak = :streak,
                company_name = COALESCE(company_name, :company_name)
                {", last_fingerprint = :fingerprint, last_etag = :etag"
                 if validators_changed else ""}
            WHERE id = :id
            """
        ),
        {
            "now": now,
            "id": company_id,
            "company_name": company_name,
            "fingerprint": result.fingerprint,
            "etag": result.etag,
            **schedule_params,
        },
    )


def _map_safe(
    mapper, raw: Dict[str, Any], board_token: str, company_name: Optional[str]
) -> Optional[MappedJob]:
    try:
        return mapper(raw, board_token, company_name)
    except (KeyError, TypeError, ValueError, OverflowError) as e:
        logger.warning(f"Error mapping board job for {board_token}: {e}")
        return None


def fetch_and_map_board(company: Company) -> BoardFetchResult:
    """Fetch a board and keep only its mapped jobs, dropping the raw payload."""
    result = fetch_board_jobs(company.provider, company.board_token, company.state)
    if result.outcome is Outcome.OK and not is_blacklisted_company(company.company_name):
        mapper = PROVIDERS[company.provider].mapper
        with stage_timer(result, "map"):
            result.mapped = [
                job
                for raw in result.jobs
                if (job := _map_safe(mapper, raw, company.board_token, company.company_name))
            ]
    if result.ok and not normalize_company(company.company_name):
        result.resolved_name, result.resolved_method = resolve_company_name(company.provider, company.board_token)
        logger.info(f"Company {company.provider}/{company.board_token}: {result.resolved_name} ({result.resolved_method})")
    for job in result.mapped:
        job.company_name = normalize_company(job.company_name) or normalize_company(company.company_name) or result.resolved_name
    result.jobs = []
    return result


def process_company(
    session, company: Company, result: BoardFetchResult, unchanged: UnchangedBatch
) -> Dict[str, int]:
    """
    Persist one company's fetched-and-mapped board result: batched job upsert,
    closure detection, and the poll outcome. Commits once per changed board;
    unchanged boards are deferred to the bulk timestamp update.

    Returns counts: fetched, mapped, upserted, inserted, closed.
    """
    counts = {"fetched": 0, "mapped": 0, "upserted": 0, "inserted": 0, "closed": 0}
    provider, board_token = company.provider, company.board_token
    with stage_timer(result, "db"):
        if result.resolved_name and result.resolved_method != "board_token":
            session.execute(text("""UPDATE ats_company SET company_name = :name WHERE id = :id
                AND (company_name IS NULL OR lower(trim(company_name)) IN ('', 'nan', 'none', 'null'))"""),
                            {"name": result.resolved_name, "id": company.id})
        now = datetime.now(timezone.utc)
        blacklisted = is_blacklisted_company(company.company_name)
        schedule = next_poll_schedule(
            Outcome.UNCHANGED_FINGERPRINT
            if blacklisted and result.outcome is Outcome.OK
            else result.outcome,
            company.unchanged_streak,
            company.consecutive_failures,
            now=now,
        )

        if not result.ok:
            _record_poll_outcome(
                session, company.id, result, company.state, now, schedule
            )
            session.commit()
            reason = "invalid token" if result.outcome is Outcome.INVALID else "fetch failed"
            logger.warning(f"Board {provider}/{board_token} poll failed ({reason})")
            return counts

        counts["fetched"] = result.fetched

        if result.unchanged:
            if result.etag == company.state.etag:
                unchanged.add(session, company.id, *schedule)
            else:
                _record_poll_outcome(
                    session, company.id, result, company.state, now, schedule,
                    store_validators=True,
                )
                session.commit()
            logger.info(f"Board {provider}/{board_token}: unchanged fetched={result.fetched}")
            return counts

        if blacklisted:
            _record_poll_outcome(
                session, company.id, result, company.state, now, schedule
            )
            session.commit()
            logger.debug(f"Skipping blacklisted company {company.company_name} ({board_token})")
            return counts

        mapped_jobs = result.mapped
        upserted = inserted = 0
        upsert_ok = True
        try:
            with session.begin_nested():
                upserted, inserted = upsert_board_jobs(
                    session, provider, board_token, mapped_jobs
                )
        except Exception as e:
            upsert_ok = False
            logger.warning(f"Error upserting {provider}/{board_token} jobs: {e}")

        closed = close_vanished_jobs(
            session, provider, board_token, {j.ats_job_id for j in mapped_jobs}, now
        )

        api_name = next((j.company_name for j in mapped_jobs if j.company_name), None)
        _record_poll_outcome(
            session, company.id, result, company.state, now, schedule,
            company_name=None if company.company_name else api_name,
            store_validators=upsert_ok,
        )
        session.commit()
        logger.info(
            f"Board {provider}/{board_token}: fetched={result.fetched} "
            f"mapped={len(mapped_jobs)} upserted={upserted} closed={closed}"
        )
        counts.update(
            mapped=len(mapped_jobs), upserted=upserted, inserted=inserted, closed=closed
        )
        return counts


def _interleave_by_provider(companies: List[Company]) -> List[Company]:
    by_provider: Dict[str, List[Company]] = defaultdict(list)
    for company in companies:
        by_provider[company.provider].append(company)
    return [
        c for group in zip_longest(*by_provider.values()) for c in group if c is not None
    ]


def claim_companies(
    session, limit: int, provider: Optional[str] = None
) -> List[Company]:
    """
    Atomically lease up to `limit` due boards, soonest-due first. SKIP LOCKED
    plus the lease keeps overlapping runs from ever receiving the same board.
    """
    if is_sqlite(session):
        now = utcnow()
        lease_until = now + timedelta(seconds=ATS_CLAIM_LEASE_SECONDS)
        params = {"now": now, "limit": limit}
        if provider:
            params["provider"] = provider
        rows = session.execute(
            text(
                f"""
                SELECT id, provider, board_token, company_name, last_fingerprint,
                       last_etag, unchanged_streak, consecutive_failures
                FROM ats_company
                WHERE active = 1 AND next_poll_at <= :now
                    AND (claimed_until IS NULL OR claimed_until < :now)
                    {"AND provider = :provider" if provider else ""}
                ORDER BY next_poll_at
                LIMIT :limit
                """
            ),
            params,
        ).all()
        if rows:
            session.execute(
                text(
                    "UPDATE ats_company SET claimed_until = :lease_until WHERE id IN :ids"
                ).bindparams(bindparam("ids", expanding=True)),
                {"lease_until": lease_until, "ids": [r.id for r in rows]},
            )
        session.commit()
        return _interleave_by_provider(
            [
                Company(
                    r.id, r.provider, r.board_token, r.company_name,
                    PollState(r.last_fingerprint, r.last_etag),
                    r.unchanged_streak, r.consecutive_failures,
                )
                for r in sorted(rows, key=lambda r: r.id)
            ]
        )

    rows = session.execute(
        text(
            f"""
            UPDATE ats_company
            SET claimed_until = now() + make_interval(secs => :lease)
            WHERE id IN (
                SELECT id FROM ats_company
                WHERE active AND next_poll_at <= now()
                    AND (claimed_until IS NULL OR claimed_until < now())
                    {"AND provider = :provider" if provider else ""}
                ORDER BY next_poll_at
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING id, provider, board_token, company_name, last_fingerprint,
                last_etag, unchanged_streak, consecutive_failures
            """
        ),
        {"lease": ATS_CLAIM_LEASE_SECONDS, "limit": limit, "provider": provider}
        if provider
        else {"lease": ATS_CLAIM_LEASE_SECONDS, "limit": limit},
    ).all()
    session.commit()
    return _interleave_by_provider(
        [
            Company(
                r.id, r.provider, r.board_token, r.company_name,
                PollState(r.last_fingerprint, r.last_etag),
                r.unchanged_streak, r.consecutive_failures,
            )
            for r in sorted(rows, key=lambda r: r.id)
        ]
    )


def release_companies(session, companies: List[Company]) -> None:
    """Return claimed-but-unprocessed boards to the queue."""
    if companies:
        session.execute(
            text("UPDATE ats_company SET claimed_until = NULL WHERE id IN :ids").bindparams(
                bindparam("ids", expanding=True)
            ),
            {"ids": [c.id for c in companies]},
        )
        session.commit()


def backlog_counts(session, provider: Optional[str] = None) -> Tuple[int, int]:
    """(active boards overdue, boards overdue by more than OVERDUE_ALERT_SECONDS)."""
    if is_sqlite(session):
        now = utcnow()
        overdue_at = now - timedelta(seconds=OVERDUE_ALERT_SECONDS)
        params: Dict[str, Any] = {"now": now, "overdue_at": overdue_at}
        if provider:
            params["provider"] = provider
        row = session.execute(
            text(
                f"""
                SELECT COALESCE(SUM(CASE WHEN next_poll_at < :now THEN 1 ELSE 0 END), 0),
                       COALESCE(SUM(CASE WHEN next_poll_at < :overdue_at THEN 1 ELSE 0 END), 0)
                FROM ats_company
                WHERE active = 1 {"AND provider = :provider" if provider else ""}
                """
            ),
            params,
        ).one()
        session.commit()
        return int(row[0]), int(row[1])
    params = {"overdue": OVERDUE_ALERT_SECONDS}
    if provider:
        params["provider"] = provider
    row = session.execute(
        text(
            f"""
            SELECT count(*) FILTER (WHERE next_poll_at < now()),
                   count(*) FILTER (
                       WHERE next_poll_at < now() - make_interval(secs => :overdue)
                   )
            FROM ats_company
            WHERE active {"AND provider = :provider" if provider else ""}
            """
        ),
        params,
    ).one()
    session.commit()
    return row[0], row[1]


class _Slowest:
    """Bounded heap of the slowest boards; labels are built only for the summary."""

    def __init__(self, size: int = 5):
        self.size = size
        self.heap: List[Tuple[float, str, str]] = []

    def add(self, seconds: float, provider: str, board_token: str) -> None:
        item = (seconds, provider, board_token)
        if len(self.heap) < self.size:
            heapq.heappush(self.heap, item)
        else:
            heapq.heappushpop(self.heap, item)

    def top(self) -> List[Dict[str, Any]]:
        return [
            {"board": f"{provider}/{token}", "seconds": round(seconds, 2)}
            for seconds, provider, token in sorted(self.heap, reverse=True)
        ]


_OUTCOME_KEYS = {
    Outcome.OK: ("changed",),
    Outcome.UNCHANGED_304: ("unchanged", "not_modified_304"),
    Outcome.UNCHANGED_FINGERPRINT: ("unchanged",),
    Outcome.INVALID: ("invalid_404",),
    Outcome.FAILED: ("failed",),
}


@dataclass
class RunStats:
    counts: Counter = field(default_factory=Counter)
    slowest_fetch: _Slowest = field(default_factory=_Slowest)
    slowest_db: _Slowest = field(default_factory=_Slowest)

    def record(self, result: BoardFetchResult, counts: Dict[str, int]) -> None:
        c = self.counts
        c["boards"] += 1
        c.update(_OUTCOME_KEYS[result.outcome])
        if result.throttled:
            c["throttled_boards"] += 1
            c["throttled_429s"] += result.throttled
        c["bytes_downloaded"] += result.bytes_downloaded
        for stage, seconds in result.timings.items():
            c[f"{stage}_seconds"] += seconds
        for key, value in counts.items():
            c[f"jobs_{key}"] += value
        for heap, stage in ((self.slowest_fetch, "fetch"), (self.slowest_db, "db")):
            heap.add(result.timings.get(stage, 0.0), result.provider, result.board_token)

    def summary(self, wall_seconds: float, concurrency: int) -> Dict[str, Any]:
        c = self.counts
        return {
            "wall_seconds": round(wall_seconds, 1),
            "concurrency": concurrency,
            **{
                key: c[key]
                for key in (
                    "boards", "unchanged", "not_modified_304", "changed", "failed",
                    "invalid_404", "throttled_boards", "throttled_429s",
                )
            },
            **{f"{s}_seconds": round(c[f"{s}_seconds"], 1) for s in ("fetch", "map", "db")},
            **{
                key: c[key]
                for key in (
                    "bytes_downloaded", "jobs_fetched", "jobs_mapped",
                    "jobs_upserted", "jobs_inserted", "jobs_closed",
                )
            },
            "slowest_fetch": self.slowest_fetch.top(),
            "slowest_db": self.slowest_db.top(),
        }


def poll_due_boards(
    session,
    concurrency: int = ATS_BOARD_CONCURRENCY,
    budget_seconds: float = ATS_POLL_BUDGET_SECONDS,
    claim_batch: int = ATS_POLL_CLAIM_BATCH,
    provider: Optional[str] = None,
    limit: Optional[int] = None,
    db_writers: int = ATS_DB_WRITERS,
    clock: Callable[[], float] = time.monotonic,
) -> Dict[str, Any]:
    """
    Claim and poll due boards until the time budget runs out or nothing is due.
    Fetches run in a bounded thread pool with a sliding window of pending
    futures, claiming a fresh batch whenever the local queue drains. Each worker
    persists its own board through one of `db_writers` dedicated sessions, so DB
    work is parallel but capped. Claims and the final flush use `session`.
    Returns the run summary.
    """
    started = clock()
    deadline = started + budget_seconds
    backlog_start = backlog_counts(session, provider)
    stats = RunStats()
    unchanged = UnchangedBatch()
    queue: deque = deque()
    claimed = 0
    exhausted = False
    deadline_hit = False
    writer_maker = sessionmaker(bind=session.get_bind(), expire_on_commit=False)
    writers: "queue_mod.Queue" = queue_mod.Queue()
    for _ in range(max(1, db_writers)):
        writers.put(writer_maker())

    def fetch_and_persist(company: Company):
        result = fetch_and_map_board(company)
        writer = writers.get()
        try:
            return result, process_company(writer, company, result, unchanged)
        except Exception as e:
            writer.rollback()
            logger.error(
                f"Error persisting board {company.provider}/{company.board_token}: {e}"
            )
            return result, {}
        finally:
            writers.put(writer)

    def next_company() -> Optional[Company]:
        nonlocal claimed, exhausted, deadline_hit
        if not queue and exhausted:
            return None
        if clock() >= deadline:
            deadline_hit = True
            return None
        if not queue:
            want = min(claim_batch, limit - claimed) if limit else claim_batch
            batch = claim_companies(session, want, provider) if want > 0 else []
            claimed += len(batch)
            queue.extend(batch)
            exhausted = len(batch) < want or (limit is not None and claimed >= limit)
        return queue.popleft() if queue else None

    try:
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            pending = {}

            def submit_next() -> None:
                company = next_company()
                if company is not None:
                    pending[executor.submit(fetch_and_persist, company)] = company

            for _ in range(concurrency * 4):
                submit_next()
            while pending:
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    company = pending.pop(future)
                    submit_next()
                    try:
                        result, counts = future.result()
                    except Exception as e:
                        logger.error(
                            f"Unexpected error fetching board {company.provider}/{company.board_token}: {e}"
                        )
                        result, counts = BoardFetchResult(company.provider, company.board_token), {}
                    stats.record(result, counts)
    finally:
        while not writers.empty():
            writers.get().close()
        unchanged.flush(session)
        released = len(queue)
        release_companies(session, list(queue))

    backlog_end = backlog_counts(session, provider)
    summary = stats.summary(clock() - started, concurrency)
    summary.update(
        claimed=claimed,
        processed=stats.counts["boards"],
        released=released,
        stop_reason="deadline"
        if deadline_hit
        else "limit"
        if limit and claimed >= limit
        else "queue_empty",
        backlog_start=backlog_start[0],
        backlog_end=backlog_end[0],
        overdue_6h_start=backlog_start[1],
        overdue_6h_end=backlog_end[1],
    )
    return summary


def main(
    argv: Optional[List[str]] = None,
    on_summary: Optional[Callable[[Dict[str, Any], Any], None]] = None,
) -> Dict[str, Any]:
    parser = argparse.ArgumentParser(description="Poll ATS job boards into job_posting")
    parser.add_argument("--provider", choices=list(PROVIDERS), default=None)
    parser.add_argument(
        "--limit", type=int, default=None, help="Claim at most N boards this run"
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=ATS_BOARD_CONCURRENCY,
        help="Max parallel board fetches (per-host cap: ATS_PROVIDER_CONCURRENCY)",
    )
    parser.add_argument(
        "--budget-seconds",
        type=float,
        default=ATS_POLL_BUDGET_SECONDS,
        help="Stop claiming new boards after this many seconds",
    )
    parser.add_argument(
        "--claim-batch", type=int, default=ATS_POLL_CLAIM_BATCH,
        help="Boards claimed per query",
    )
    parser.add_argument(
        "--db-writers", type=int, default=ATS_DB_WRITERS,
        help="Parallel DB writer sessions",
    )
    args = parser.parse_args(argv)

    caps = {provider: limiter.rps for provider, limiter in _provider_rate_limiters.items()}
    logger.info(
        f"Starting ATS board poller (concurrency={args.concurrency}, "
        f"per_provider={ATS_PROVIDER_CONCURRENCY}, budget={args.budget_seconds}s, "
        f"claim_batch={args.claim_batch}, "
        f"max_rps={caps})."
    )
    with get_session(pool_size=args.db_writers + 1) as session:
        summary_session = sessionmaker(bind=session.get_bind(), expire_on_commit=False)
        writers = 1 if is_sqlite(session) else args.db_writers
        summary = poll_due_boards(
            session,
            concurrency=args.concurrency,
            budget_seconds=args.budget_seconds,
            claim_batch=args.claim_batch,
            provider=args.provider,
            limit=args.limit,
            db_writers=writers,
        )
    logger.info(f"ATS board poller summary {json.dumps(summary)}")
    if on_summary is not None:
        on_summary(summary, summary_session)
    return summary


if __name__ == "__main__":
    main()
