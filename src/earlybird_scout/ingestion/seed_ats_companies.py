"""Seed ats_company rows from explicit provider:token specs or existing job_posting URLs."""

import argparse
from typing import Dict, List, Tuple

from sqlalchemy import text

from earlybird_scout.common.config import get_session
from earlybird_scout.common.logging import get_logger
from earlybird_scout.ingestion.boards import upsert_ats_companies
from earlybird_scout.ingestion.utils import AtsJobRef, parse_ats_url

logger = get_logger("earlybird_scout-seed-ats")


def parse_board_specs(specs: List[str]) -> List[AtsJobRef]:
    refs: List[AtsJobRef] = []
    for raw in specs:
        raw = raw.strip()
        if not raw:
            continue
        if "://" in raw:
            ref = parse_ats_url(raw)
            if ref and ref.board_token:
                refs.append(AtsJobRef(provider=ref.provider, board_token=ref.board_token))
            continue
        if ":" not in raw:
            raise ValueError(f"Expected provider:board_token or ATS URL, got {raw!r}")
        provider, token = raw.split(":", 1)
        refs.append(AtsJobRef(provider=provider.strip().lower(), board_token=token.strip()))
    return refs


def seed_from_job_postings(session, dry_run: bool = False) -> int:
    rows = session.execute(
        text(
            """
            SELECT application_url, company_name
            FROM job_posting
            WHERE application_url IS NOT NULL
            """
        )
    ).fetchall()

    company_names: Dict[Tuple[str, str], str] = {}
    refs: List[AtsJobRef] = []
    for url, company_name in rows:
        ref = parse_ats_url(url)
        if not ref or not ref.board_token:
            continue
        refs.append(ref)
        key = (ref.provider, ref.board_token)
        if company_name and key not in company_names:
            company_names[key] = company_name

    if dry_run:
        unique = {(r.provider, r.board_token) for r in refs}
        logger.info("Dry run: would seed %s unique boards", len(unique))
        return len(unique)
    return upsert_ats_companies(
        session, refs, discovered_via="backfill", company_names=company_names
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed ATS company boards into ats_company")
    parser.add_argument(
        "boards",
        nargs="*",
        help="Optional provider:token pairs (e.g. greenhouse:databricks ashby:clickhouse) or ATS URLs",
    )
    parser.add_argument("--from-postings", action="store_true", help="Backfill boards from job_posting URLs")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--db-url", default=None, help="Database URL (defaults to DATABASE_URL)")
    args = parser.parse_args()

    with get_session(args.db_url) as session:
        if args.boards:
            refs = parse_board_specs(args.boards)
            if args.dry_run:
                logger.info("Dry run: would seed %s boards", len(refs))
            else:
                count = upsert_ats_companies(session, refs, discovered_via="seed")
                logger.info("Seeded %s boards", count)
        if args.from_postings:
            count = seed_from_job_postings(session, dry_run=args.dry_run)
            logger.info("Processed %s boards from job_posting", count)


if __name__ == "__main__":
    main()
