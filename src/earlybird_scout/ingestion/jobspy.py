"""Scrape job postings via python-jobspy for active search profiles or custom targets."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
import math
from typing import Any, Callable, List, Optional, Sequence

from jobspy import scrape_jobs
import requests
from sqlalchemy import text

from earlybird_scout.common.config import get_session
from earlybird_scout.common.logging import get_logger
from earlybird_scout.common.models import JobPosting
from earlybird_scout.ingestion.boards import upsert_ats_companies, upsert_job_postings
from earlybird_scout.ingestion.config import COMPANY_BLACKLIST
from earlybird_scout.ingestion.salary import annualize, extract_annualized_usd
from earlybird_scout.ingestion.utils import (
    detect_is_remote,
    is_blacklisted_company,
    normalize_greenhouse_url,
    normalize_title,
    parse_ats_url,
    set_application_provider,
)

logger = get_logger("earlybird_scout-jobspy")

HOURS_OLD_CAP = 504
RESULTS_PER_DAY = 60
RESULTS_WANTED_FLOOR = 75
RESULTS_WANTED_CAP = 300


@dataclass(frozen=True)
class JobSpyTarget:
    title: str
    last_search_timestamp: Optional[datetime] = None
    id: Optional[int] = None


def compute_since_hours(
    last_search_timestamp: Optional[datetime],
    floor: int = 24,
    cap: int = HOURS_OLD_CAP,
    buffer: int = 6,
) -> int:
    if last_search_timestamp is None:
        return cap
    last = last_search_timestamp
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    gap = math.ceil((datetime.now(timezone.utc) - last).total_seconds() / 3600)
    return max(floor, min(cap, gap + buffer))


def resolve_url(url: str, timeout: int = 10) -> str:
    try:
        resp = requests.head(
            url,
            allow_redirects=True,
            timeout=timeout,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
                )
            },
        )
        return resp.url
    except Exception:
        return url


def structured_usd_salary(low, high, currency, interval):
    if not isinstance(currency, str) or currency.upper() != "USD":
        return None, None

    def amount(value):
        return (
            float(value)
            if isinstance(value, (int, float)) and math.isfinite(value) and value > 0
            else None
        )

    try:
        return annualize(amount(low), amount(high), interval)
    except (KeyError, AttributeError):
        return None, None


def _default_posting_factory(fields: dict[str, Any], _search_title: Optional[str]) -> JobPosting:
    return JobPosting(**fields)


def generate_job_postings(
    job_postings_df,
    search_title: Optional[str] = None,
    posting_factory: Optional[Callable[[dict[str, Any], Optional[str]], Any]] = None,
) -> List[Any]:
    if "job_url_direct" not in job_postings_df.columns:
        logger.warning(
            "No job_url_direct column found in job postings dataframe for %s",
            search_title,
        )
        return []

    df = job_postings_df.dropna(subset=["job_url_direct"]).copy()
    if df.empty:
        return []

    df["min_amount"] = df["min_amount"].fillna(-1)
    df["max_amount"] = df["max_amount"].fillna(-1)
    df["date_posted"] = df["date_posted"].fillna(datetime.now(timezone.utc))
    df["is_remote"] = df["is_remote"].fillna(False)
    df["emails"] = df["emails"].fillna("")

    grnh_mask = df["job_url_direct"].str.contains("grnh.se", case=False, na=False)
    if grnh_mask.any():
        indices = df[grnh_mask].index.tolist()
        logger.info("Resolving %s grnh.se short URLs", len(indices))
        with ThreadPoolExecutor(max_workers=5) as executor:
            futures = {
                executor.submit(resolve_url, df.at[idx, "job_url_direct"]): idx
                for idx in indices
            }
            for future in as_completed(futures):
                idx = futures[future]
                short_url = df.at[idx, "job_url_direct"]
                resolved = future.result()
                if resolved and resolved != short_url:
                    logger.info("Resolved %s -> %s", short_url, resolved)
                    df.at[idx, "job_url_direct"] = resolved

    df["application_provider"] = df["job_url_direct"].apply(set_application_provider)
    df = df[~df["company"].apply(is_blacklisted_company)]

    factory = posting_factory or _default_posting_factory
    values: List[Any] = []
    for posting in df.itertuples():
        application_url: str = posting.job_url_direct
        if not application_url:
            continue

        if posting.application_provider == "greenhouse":
            application_url = normalize_greenhouse_url(application_url)

        is_remote = detect_is_remote(
            location=posting.location,
            title=posting.title,
            description=posting.description,
            is_remote_flag=bool(posting.is_remote),
        )

        if getattr(posting, "salary_source", None) == "description":
            salary_low, salary_high = extract_annualized_usd(posting.description)
        else:
            salary_low, salary_high = structured_usd_salary(
                posting.min_amount,
                posting.max_amount,
                getattr(posting, "currency", None),
                getattr(posting, "interval", None),
            )
        if salary_low is None and salary_high is None:
            salary_low, salary_high = extract_annualized_usd(posting.description)

        fields = dict(
            title=posting.title,
            normalized_title=normalize_title(posting.title),
            location=posting.location,
            is_remote=is_remote,
            date_posted=posting.date_posted,
            job_level=getattr(posting, "job_level", None),
            salary_low=salary_low,
            salary_high=salary_high,
            emails=posting.emails,
            application_provider=posting.application_provider,
            application_url=application_url,
            source=getattr(posting, "site", "jobspy"),
            source_url=getattr(posting, "job_url", None),
            company_name=posting.company,
            company_industry=getattr(posting, "company_industry", None),
            description=posting.description,
        )
        values.append(factory(fields, search_title))

    return values


def record_jobspy_companies(
    session,
    job_postings: Sequence[Any],
    upsert_companies_fn: Optional[Callable[..., int]] = None,
) -> int:
    """Discover ATS boards seen in scraped postings into ats_company."""
    refs = []
    company_names = {}
    for posting in job_postings:
        ref = parse_ats_url(posting.application_url)
        if ref and ref.board_token:
            refs.append(ref)
            if posting.company_name:
                company_names.setdefault(
                    (ref.provider, ref.board_token), posting.company_name
                )
    if not refs:
        return 0
    if upsert_companies_fn is not None:
        return upsert_companies_fn(
            session, refs, discovered_via="jobspy", company_names=company_names
        )
    return upsert_ats_companies(
        session, refs, discovered_via="jobspy", company_names=company_names
    )


def get_active_profile_titles(session) -> List[JobSpyTarget]:
    rows = session.execute(
        text(
            """
            WITH ranked AS (
                SELECT id,
                       job_title,
                       last_search_timestamp,
                       ROW_NUMBER() OVER (
                           PARTITION BY lower(trim(job_title))
                           ORDER BY last_search_timestamp DESC NULLS LAST, id DESC
                       ) AS rn
                FROM search_profile
                WHERE active = true
            )
            SELECT id, job_title, last_search_timestamp
            FROM ranked
            WHERE rn = 1
            """
        )
    ).mappings()
    return [
        JobSpyTarget(
            id=r["id"],
            title=r["job_title"],
            last_search_timestamp=r["last_search_timestamp"],
        )
        for r in rows
    ]


def run_jobspy_targets(
    session: Any,
    targets: Sequence[JobSpyTarget],
    *,
    upsert_postings_fn: Optional[Callable[[Any, List[Any], str], int]] = None,
    upsert_companies_fn: Optional[Callable[..., int]] = None,
    on_target_done: Optional[Callable[[Any, JobSpyTarget], None]] = None,
    posting_factory: Optional[Callable[[dict[str, Any], Optional[str]], Any]] = None,
    site_name: Optional[List[str]] = None,
    location: str = "United States",
    country_indeed: str = "USA",
    hours_old_override: Optional[int] = None,
    results_wanted_override: Optional[int] = None,
    is_remote: bool = True,
    proxies: Optional[List[str]] = None,
) -> dict[str, int]:
    total_raw = 0
    total_valid = 0
    total_inserted = 0
    total_boards = 0

    upsert_postings = upsert_postings_fn or upsert_job_postings
    sites = site_name or ["indeed"]

    for index, target in enumerate(targets):
        try:
            hours_old = (
                hours_old_override
                if hours_old_override is not None
                else compute_since_hours(target.last_search_timestamp)
            )
            results_wanted = (
                results_wanted_override
                if results_wanted_override is not None
                else min(
                    RESULTS_WANTED_CAP,
                    max(
                        RESULTS_WANTED_FLOOR,
                        math.ceil(hours_old / 24) * RESULTS_PER_DAY,
                    ),
                )
            )
            logger.info(
                "Search window for %s: %sh, %s results",
                target.title,
                hours_old,
                results_wanted,
            )
            search_term = f"{target.title} NOT ({', '.join(COMPANY_BLACKLIST)})"
            logger.info(
                "Scraping job postings (%s/%s) for %s",
                index + 1,
                len(targets),
                target.title,
            )
            df = scrape_jobs(
                site_name=sites,
                search_term=search_term,
                location=location,
                results_wanted=results_wanted,
                hours_old=hours_old,
                country_indeed=country_indeed,
                enforce_annual_salary=True,
                is_remote=is_remote,
                proxies=proxies if proxies is not None else [],
            )
            total_raw += len(df)
            postings = generate_job_postings(
                df, search_title=target.title, posting_factory=posting_factory
            )
            total_valid += len(postings)
            logger.info(
                "Found %s valid postings (of %s raw) for %s",
                len(postings),
                len(df),
                target.title,
            )
            if postings:
                total_inserted += upsert_postings(session, postings, "jobspy")
                total_boards += record_jobspy_companies(
                    session, postings, upsert_companies_fn=upsert_companies_fn
                )
            if on_target_done is not None:
                on_target_done(session, target)
        except Exception as exc:
            session.rollback()
            logger.error("Error processing target %s: %s", target.title, exc, exc_info=True)
            continue

    return {
        "targets": len(targets),
        "raw": total_raw,
        "valid": total_valid,
        "inserted": total_inserted,
        "boards_discovered": total_boards,
    }


def _update_profile_timestamp(session: Any, target: JobSpyTarget) -> None:
    session.execute(
        text(
            "UPDATE search_profile SET last_search_timestamp = CURRENT_TIMESTAMP "
            "WHERE lower(trim(job_title)) = lower(trim(:title))"
        ),
        {"title": target.title},
    )
    session.commit()


def scrape_and_ingest(
    titles: Optional[List[str]] = None,
    location: str = "United States",
    hours_old: Optional[int] = None,
    results_wanted: Optional[int] = None,
    db_url: Optional[str] = None,
) -> dict[str, int]:
    logger.info("Starting JobSpy scraper")
    with get_session(db_url) as session:
        if titles:
            targets = [JobSpyTarget(title=t) for t in titles]
            on_done = None
        else:
            targets = get_active_profile_titles(session)
            on_done = _update_profile_timestamp
        summary = run_jobspy_targets(
            session,
            targets,
            on_target_done=on_done,
            location=location,
            hours_old_override=hours_old,
            results_wanted_override=results_wanted,
        )
    logger.info("JobSpy scraper finished: %s", summary)
    return summary


def run_scraper(
    titles: Optional[List[str]] = None,
    location: str = "United States",
    hours_old_override: Optional[int] = None,
    db_url: Optional[str] = None,
) -> int:
    summary = scrape_and_ingest(
        titles=titles,
        location=location,
        hours_old=hours_old_override,
        db_url=db_url,
    )
    return summary["inserted"]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ingest job postings via python-jobspy for active search profiles"
    )
    parser.add_argument(
        "--title",
        action="append",
        dest="titles",
        help="Optional explicit job title(s) to scrape instead of reading search_profile",
    )
    parser.add_argument("--location", default="United States")
    parser.add_argument("--hours-old", type=int, default=None)
    parser.add_argument("--db-url", default=None)
    args = parser.parse_args()
    run_scraper(
        titles=args.titles,
        location=args.location,
        hours_old_override=args.hours_old,
        db_url=args.db_url,
    )


if __name__ == "__main__":
    main()
