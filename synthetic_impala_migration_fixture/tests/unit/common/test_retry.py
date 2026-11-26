import pytest

from synthmart.common.retry import retry


def test_retries_then_succeeds_with_linear_backoff():
    sleeps, calls = [], []

    @retry(times=3, delay_seconds=2, sleep=sleeps.append)
    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise IOError("metastore timeout")
        return "ok"

    assert flaky() == "ok"
    assert sleeps == [2, 4]


def test_gives_up_after_max_attempts():
    sleeps = []

    @retry(times=2, delay_seconds=1, exceptions=(IOError,), sleep=sleeps.append)
    def always_fails():
        raise IOError("nope")

    with pytest.raises(IOError):
        always_fails()
    assert sleeps == [1]


def test_unlisted_exceptions_are_not_retried():
    sleeps = []

    @retry(times=5, exceptions=(IOError,), sleep=sleeps.append)
    def bad():
        raise ValueError("bad input")

    with pytest.raises(ValueError):
        bad()
    assert sleeps == []
    assert bad.__name__ == "bad"
