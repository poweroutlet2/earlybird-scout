"""Backfill embeddings for open job postings in batches."""

import argparse

from earlybird_scout.common.config import get_engine
from earlybird_scout.common.logging import get_logger
from earlybird_scout.matcher.v2 import embed_jobs, stream_jobs
from earlybird_scout.matcher.v2_clients import Clients
from earlybird_scout.matcher.v2_config import CONFIG

logger = get_logger("earlybird_scout-embedding-backfill")


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill embeddings for open job postings")
    parser.add_argument("--batch-size", type=int, default=CONFIG.chunk_size)
    parser.add_argument("--budget", type=float, default=2.0)
    args = parser.parse_args()
    engine = get_engine()
    client = Clients(engine, args.budget)
    count = 0
    for jobs in stream_jobs(
        engine, backfill=True, chunk_size=args.batch_size, embedding_only=True
    ):
        embed_jobs(engine, jobs, client, write=True)
        count += len(jobs)
    logger.info("Embedded %s postings", count)


if __name__ == "__main__":
    main()
