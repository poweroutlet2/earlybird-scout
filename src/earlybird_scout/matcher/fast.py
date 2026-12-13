"""Fast matcher daemon: keeps an in-memory posting index and serves backfills + incremental runs."""

import os
import signal
import threading
import time

from sqlalchemy import text

from earlybird_scout.common.logging import get_logger
from earlybird_scout.matcher import helpers, v2

logger = get_logger("earlybird_scout-fast-matcher")

POLL_INTERVAL_SECONDS = float(os.getenv("FAST_MATCHER_POLL_SECONDS", "5"))
INCREMENTAL_INTERVAL_SECONDS = float(os.getenv("FAST_MATCHER_INCREMENTAL_SECONDS", "300"))


def run_backfill_for_profile(search_id: int) -> int:
    adapter = helpers.get_adapter()
    with helpers.engine.connect() as conn:
        searches = adapter.load_searches(conn, search_id=search_id)
    if not searches:
        return 0
    matched = v2.match_one(
        helpers.engine, searches[0], backfill=True, adapter=adapter
    )
    adapter.on_matches_written(search_id=search_id)
    return matched


def find_pending_backfills() -> list[int]:
    adapter = helpers.get_adapter()
    with helpers.engine.connect() as conn:
        rows = conn.execute(
            text(
                f"SELECT id FROM {adapter.search_table} "
                "WHERE needs_backfill = true ORDER BY updated_at ASC LIMIT 20"
            )
        ).scalars()
        return list(rows)


def serve(stop_event: threading.Event | None = None) -> None:
    stop = stop_event or threading.Event()
    last_incremental = 0.0

    logger.info("Fast matcher started")
    while not stop.is_set():
        for search_id in find_pending_backfills():
            if stop.is_set():
                break
            try:
                count = run_backfill_for_profile(search_id)
                logger.info("Backfill search %s -> %s matches", search_id, count)
            except Exception as exc:
                logger.exception("Backfill failed for search %s: %s", search_id, exc)

        if time.monotonic() - last_incremental >= INCREMENTAL_INTERVAL_SECONDS:
            try:
                v2.run_once(helpers.engine, adapter=helpers.get_adapter())
                last_incremental = time.monotonic()
            except Exception as exc:
                logger.exception("Incremental match run failed: %s", exc)

        stop.wait(POLL_INTERVAL_SECONDS)


def main() -> None:
    stop = threading.Event()

    def _handle(_sig, _frame):
        stop.set()

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)
    serve(stop)


if __name__ == "__main__":
    main()
