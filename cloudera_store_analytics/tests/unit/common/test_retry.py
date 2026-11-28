"""Tests for store_analytics.common.retry."""
import logging

import pytest

from store_analytics.common import retry as retry_mod
from store_analytics.common.retry import call_with_retry, compute_delays, retry


class TransientError(Exception):
    pass


class FatalError(Exception):
    pass


@pytest.fixture
def sleeps(monkeypatch):
    recorded = []
    monkeypatch.setattr(retry_mod.time, "sleep", recorded.append)
    return recorded


def flaky(failures, exc_type=TransientError, result="ok"):
    """Callable failing ``failures`` times before returning ``result``."""
    state = {"calls": 0}

    def func(*args, **kwargs):
        state["calls"] += 1
        if state["calls"] <= failures:
            raise exc_type("failure %d" % state["calls"])
        return result, args, kwargs

    func.state = state
    return func


def test_decorator_retries_until_success(sleeps):
    func = flaky(2)
    wrapped = retry(max_attempts=3, delay_seconds=5, backoff=2.0, exceptions=(TransientError,))(func)
    result, args, kwargs = wrapped(1, key="value")
    assert result == "ok"
    assert args == (1,) and kwargs == {"key": "value"}
    assert func.state["calls"] == 3
    assert sleeps == [5.0, 10.0]


def test_decorator_reraises_after_last_attempt(sleeps):
    func = flaky(10)
    wrapped = retry(max_attempts=3, delay_seconds=1, exceptions=TransientError)(func)
    with pytest.raises(TransientError, match="failure 3"):
        wrapped()
    assert func.state["calls"] == 3
    assert sleeps == [1.0, 2.0]


def test_other_exceptions_are_not_retried(sleeps):
    func = flaky(1, exc_type=FatalError)
    wrapped = retry(max_attempts=5, exceptions=(TransientError,))(func)
    with pytest.raises(FatalError):
        wrapped()
    assert func.state["calls"] == 1
    assert sleeps == []


def test_single_attempt_never_sleeps(sleeps):
    wrapped = retry(max_attempts=1)(flaky(1))
    with pytest.raises(TransientError):
        wrapped()
    assert sleeps == []


def test_wraps_preserves_metadata():
    @retry(max_attempts=2, delay_seconds=0)
    def refresh_mart():
        """Refresh the mart."""
        return 42

    assert refresh_mart.__name__ == "refresh_mart"
    assert refresh_mart.__doc__ == "Refresh the mart."
    assert refresh_mart.retry_policy["max_attempts"] == 2
    assert refresh_mart() == 42


def test_retry_warnings_are_logged(sleeps, caplog):
    logger = logging.getLogger("tests.retry")
    wrapped = retry(max_attempts=2, delay_seconds=3, exceptions=TransientError, logger=logger)(flaky(1))
    with caplog.at_level(logging.WARNING, logger="tests.retry"):
        wrapped()
    assert any("attempt 1/2" in record.getMessage() for record in caplog.records)


def test_call_with_retry_strips_reserved_kwargs(sleeps):
    func = flaky(1)
    result, args, kwargs = call_with_retry(func, "a", timeout=30, retry_attempts=2, retry_delay=7,
                                           retry_exceptions=(TransientError,))
    assert result == "ok"
    assert args == ("a",)
    assert kwargs == {"timeout": 30}
    assert sleeps == [7.0]


def test_call_with_retry_predicate_stops_retrying(sleeps):
    func = flaky(5)
    with pytest.raises(TransientError):
        call_with_retry(func, retry_attempts=5, retry_delay=1, retry_if=lambda exc: "failure 1" not in str(exc))
    assert func.state["calls"] == 1
    assert sleeps == []


def test_call_with_retry_predicate_allows_retry(sleeps):
    func = flaky(2)
    result, _, _ = call_with_retry(func, retry_attempts=3, retry_delay=0, retry_if=lambda exc: True)
    assert result == "ok"
    assert sleeps == [0.0, 0.0]


def test_jitter_adds_bounded_random_delay(sleeps, monkeypatch):
    monkeypatch.setattr(retry_mod.random, "uniform", lambda low, high: high)
    call_with_retry(flaky(1), retry_attempts=2, retry_delay=10, retry_jitter=0.5)
    assert sleeps == [15.0]


def test_compute_delays_exponential_and_capped():
    assert compute_delays(4, 5, 2.0) == [5.0, 10.0, 20.0]
    assert compute_delays(1, 5, 2.0) == []
    assert compute_delays(5, 100, 3.0, max_delay=300) == [100.0, 300.0, 300.0, 300.0]


@pytest.mark.parametrize("kwargs", [
    {"max_attempts": 0},
    {"delay_seconds": -1},
    {"backoff": 0.5},
])
def test_invalid_policy_rejected(kwargs):
    with pytest.raises(ValueError):
        retry(**kwargs)


def test_invalid_exception_types_rejected():
    with pytest.raises(TypeError):
        retry(exceptions=("not-an-exception",))
    with pytest.raises(ValueError):
        call_with_retry(lambda: None, retry_exceptions=())
