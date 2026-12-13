"""Embed open job postings in batches."""

import argparse

from earlybird_scout.common.logging import get_logger
from earlybird_scout.matcher.helpers import engine
from earlybird_scout.matcher.v2 import embed_new_postings

logger = get_logger("earlybird_scout-embedding-backfill")


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill embeddings for open job postings")
    parser.add_argument("--limit", type=int, default=5000)
    args = parser.parse_args()
    count = embed_new_postings(engine, limit=args.limit)
    logger.info("Embedded %s postings", count)


if __name__ == "__main__":
    main()
