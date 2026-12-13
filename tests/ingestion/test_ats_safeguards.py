import threading
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest

from earlybird_scout.ingestion import ats_boards


class FakeClock:
    def __init__(self):
        self.now = 10.0
        self.sleeps = []

    def clock(self):
        return self.now

    def sleep(self, delay):
        self.sleeps.append(delay)
        self.now += delay


def test_rate_limiter_spaces_acquires():
    clock = FakeClock()
    limiter = ats_boards._RateLimiter(2, clock.clock, clock.sleep)
    starts = []
    for _ in range(6):
        limiter.acquire()
        starts.append(clock.now)
    assert all(b - a >= 0.5 for a, b in zip(starts, starts[1:]))
    assert clock.sleeps == [0.5] * 5


def test_concurrent_acquires_reserve_distinct_starts_and_sleep_outside_lock():
    local = threading.local()
    sleepers = threading.Barrier(7)

    def sleep(delay):
        sleepers.wait(timeout=5)
        local.now += delay

    limiter = ats_boards._RateLimiter(2, lambda: local.now, sleep)
    begin = threading.Barrier(8)

    def acquire(_):
        local.now = 10.0
        begin.wait(timeout=5)
        limiter.acquire()
        return local.now

    with ThreadPoolExecutor(max_workers=8) as pool:
        starts = sorted(pool.map(acquire, range(8)))
    assert starts == [10 + i * 0.5 for i in range(8)]


@pytest.mark.parametrize("rps", [0, -1])
def test_disabled_rate_limiter_never_sleeps(rps):
    clock, sleep = mock.Mock(), mock.Mock()
    limiter = ats_boards._RateLimiter(rps, clock, sleep)
    for _ in range(5):
        limiter.acquire()
    clock.assert_not_called()
    sleep.assert_not_called()


def test_provider_rate_caps_from_environment(monkeypatch):
    for provider in ats_boards.PROVIDERS:
        monkeypatch.delenv(f"ATS_{provider.upper()}_MAX_RPS", raising=False)
    assert {p: lim.rps for p, lim in ats_boards._build_rate_limiters().items()} == {
        "greenhouse": 2,
        "ashby": 2,
        "lever": 1,
    }
    monkeypatch.setenv("ATS_GREENHOUSE_MAX_RPS", "3.5")
    monkeypatch.setenv("ATS_ASHBY_MAX_RPS", "0")
    monkeypatch.setenv("ATS_LEVER_MAX_RPS", "-2")
    assert {p: lim.rps for p, lim in ats_boards._build_rate_limiters().items()} == {
        "greenhouse": 3.5,
        "ashby": 0,
        "lever": -2,
    }


def test_every_get_acquires_provider_limiter(monkeypatch):
    limiter = mock.Mock()
    monkeypatch.setitem(ats_boards._provider_rate_limiters, "greenhouse", limiter)
    response = mock.Mock(status_code=200, content=b"{}", headers={})
    response.raw.retries.history = ()
    response.json.return_value = {}
    with mock.patch.object(ats_boards._SESSION, "get", return_value=response) as get:
        get.side_effect = lambda *a, **kw: (limiter.acquire.assert_called(), response)[1]
        for _ in range(2):
            ats_boards._request_json(
                "greenhouse",
                "https://example.invalid",
                ats_boards.BoardFetchResult("greenhouse", "acme"),
            )
    assert limiter.acquire.call_count == 2


def test_main_invokes_on_summary_hook(monkeypatch):
    summary = {"processed": 4, "throttled_429s": 2, "throttled_boards": 1}
    factory = mock.MagicMock()
    hook = mock.Mock()
    monkeypatch.setattr("sys.argv", ["ats_boards"])
    with (
        mock.patch.object(ats_boards, "get_session"),
        mock.patch.object(ats_boards, "sessionmaker", return_value=factory),
        mock.patch.object(ats_boards, "poll_due_boards", return_value=summary),
    ):
        ats_boards.main(on_summary=hook)
    hook.assert_called_once_with(summary, factory)
