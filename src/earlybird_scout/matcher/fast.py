"""Run independent backfill and ongoing matching loops."""

from concurrent.futures import ThreadPoolExecutor
import logging
import os
import signal
from threading import Event, Thread
from time import monotonic

from earlybird_scout.matcher import helpers, v2

log = logging.getLogger(__name__)


def poll(
    engine,
    executor=None,
    pending=None,
    capacity=2,
    served=None,
    retry_after=None,
):
    adapter = helpers.get_adapter()
    with engine.connect() as conn:
        ids = adapter.find_pending_backfill_ids(conn)
        eligible = {s["id"] for s in v2.load_searches(conn) if v2.has_resume(s)}
    if served is not None:
        ids.sort(key=lambda sid: served.get(sid, 0))
    for search_id in ids:
        if retry_after is not None and retry_after.get(search_id, 0) > monotonic():
            continue
        if search_id not in eligible:
            continue
        if executor is None:
            process_search(search_id)
        elif search_id not in pending and len(pending) < capacity:
            pending[search_id] = executor.submit(process_search, search_id)
            if served is not None:
                served[search_id] = monotonic()


def process_search(search_id):
    started = monotonic()
    try:
        v2._match(subscription_id=search_id)
        helpers.get_adapter().on_matches_written(search_id=search_id)
        return 0
    except v2.BudgetBusy:
        return 3
    except v2.BudgetExhausted:
        return 60
    except Exception:
        log.exception("Fast search %s failed", search_id)
        return 60
    finally:
        log.info("Fast search %s total=%.3fs", search_id, monotonic() - started)


def eligible_searches(engine):
    with engine.connect() as conn:
        return [s for s in v2.load_searches(conn) if v2.has_resume(s)]


def run_ongoing(stop, interval):
    while not stop.wait(interval):
        try:
            v2.run()
        except Exception:
            log.exception("Ongoing matcher run failed")


def main():
    engine = helpers.get_engine_instance()

    logging.basicConfig(level=logging.INFO)
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    interval = max(1.0, float(os.getenv("MATCH_FAST_POLL_SECONDS", "3")))
    workers = max(1, int(os.getenv("MATCH_FAST_WORKERS", "2")))
    ongoing_interval = min(
        86400.0, float(os.getenv("MATCH_ONGOING_INTERVAL_SECONDS", "600"))
    )
    ongoing = None
    if ongoing_interval > 0:
        ongoing = Thread(
            target=run_ongoing, args=(stop, max(1.0, ongoing_interval)), daemon=True
        )
        ongoing.start()
    pending = {}
    served = {}
    retry_after = {}
    with ThreadPoolExecutor(max_workers=workers) as executor:
        while not stop.is_set():
            for sid, future in list(pending.items()):
                if future.done():
                    delay = future.result()
                    if delay:
                        retry_after[sid] = monotonic() + delay
                    del pending[sid]
            retry_after = {
                sid: until for sid, until in retry_after.items() if until > monotonic()
            }
            try:
                from earlybird_scout.matcher.memory_index import fast_index

                if monotonic() >= max(
                    fast_index.refreshed + fast_index.refresh_seconds,
                    fast_index.retry_after,
                ):
                    fast_index.refresh(
                        engine,
                        v2.budgeted_client(engine, len(eligible_searches(engine))),
                    )
            except Exception:
                log.exception(
                    "Posting index warm refresh failed; polling will continue"
                )
            try:
                poll(engine, executor, pending, workers, served, retry_after)
            except Exception:
                log.exception("Fast matcher poll failed")
            stop.wait(interval)
    if ongoing is not None:
        ongoing.join()


if __name__ == "__main__":
    main()
