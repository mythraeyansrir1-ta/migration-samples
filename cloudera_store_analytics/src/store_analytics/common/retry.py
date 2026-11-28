"""Retry helpers for flaky cluster and database calls.

The edge node talks to several services that fail transiently: NameNode fail-overs
(``StandbyException``), HiveServer2 restarts behind the load balancer, impalad catalog
updates and the ERP database's nightly maintenance window.  Instead of hand-written
``for attempt in range(3)`` loops, call sites use the :func:`retry` decorator::

    @retry(max_attempts=4, delay_seconds=10, exceptions=(ExternalCommandError,))
    def refresh_mart():
        impala_utils.refresh_table("synth_mart.daily_store_sales")

or :func:`call_with_retry` for one-off calls.  ``call_with_retry`` takes the retry policy
through reserved keyword arguments that are removed before the wrapped function runs::

    result = call_with_retry(run_external_command, cmd, timeout=600,
                             retry_attempts=5, retry_delay=30,
                             retry_exceptions=(ExternalCommandError,),
                             retry_if=is_transient_error)

Back-off is exponential (``delay_seconds * backoff ** (attempt - 1)``) and every single
sleep is capped at :data:`MAX_DELAY_SECONDS`.
"""
import functools
import logging
import random
import time

LOG = logging.getLogger(__name__)

#: Upper bound for one sleep.  Without the cap a 6-attempt policy with a 30s base delay
#: and backoff 2.0 slept 16 minutes before its last attempt and pushed the daily chain
#: past its SLA (RDE-1290).
MAX_DELAY_SECONDS = 300

DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_DELAY_SECONDS = 5
DEFAULT_BACKOFF = 2.0

#: Keyword arguments consumed by :func:`call_with_retry` itself.
RESERVED_KWARGS = (
    "retry_attempts",
    "retry_delay",
    "retry_backoff",
    "retry_exceptions",
    "retry_logger",
    "retry_if",
    "retry_jitter",
)


def _normalize_exceptions(exceptions):
    """Accept a single exception class or an iterable of them; return a tuple."""
    if isinstance(exceptions, type) and issubclass(exceptions, BaseException):
        return (exceptions,)
    exc_types = tuple(exceptions or ())
    if not exc_types:
        raise ValueError("at least one exception type is required")
    for exc_type in exc_types:
        if not (isinstance(exc_type, type) and issubclass(exc_type, BaseException)):
            raise TypeError("not an exception type: %r" % (exc_type,))
    return exc_types


def _validate_policy(max_attempts, delay_seconds, backoff):
    if int(max_attempts) < 1:
        raise ValueError("max_attempts must be >= 1, got %r" % (max_attempts,))
    if float(delay_seconds) < 0:
        raise ValueError("delay_seconds must be >= 0, got %r" % (delay_seconds,))
    if float(backoff) < 1.0:
        raise ValueError("backoff must be >= 1.0, got %r" % (backoff,))


def compute_delays(max_attempts, delay_seconds=DEFAULT_DELAY_SECONDS, backoff=DEFAULT_BACKOFF,
                   max_delay=MAX_DELAY_SECONDS):
    """Return the sleeps between attempts (``max_attempts - 1`` values, in seconds)."""
    _validate_policy(max_attempts, delay_seconds, backoff)
    delays = []
    delay = float(delay_seconds)
    for _ in range(int(max_attempts) - 1):
        delays.append(min(delay, float(max_delay)))
        delay *= float(backoff)
    return delays


def _describe(func):
    name = getattr(func, "__qualname__", None) or getattr(func, "__name__", None)
    return name or repr(func)


def _execute(func, args, kwargs, max_attempts, delay_seconds, backoff, exceptions,
             logger=None, retry_if=None, jitter=0.0):
    """Run ``func`` under the given policy; re-raise the last exception when exhausted."""
    log = logger or LOG
    delays = compute_delays(max_attempts, delay_seconds, backoff)
    name = _describe(func)
    attempt = 0
    while True:
        attempt += 1
        try:
            return func(*args, **kwargs)
        except exceptions as exc:
            if retry_if is not None and not retry_if(exc):
                log.debug("%s raised a non-retryable %s: %s", name, type(exc).__name__, exc)
                raise
            if attempt >= max_attempts:
                log.error("%s failed after %d attempt(s): %s", name, attempt, exc)
                raise
            sleep_for = delays[attempt - 1]
            if jitter:
                # spread out parallel ingest threads that hit the same NameNode blip
                sleep_for += random.uniform(0, sleep_for * float(jitter))
            log.warning("%s failed on attempt %d/%d (%s: %s); retrying in %.1fs",
                        name, attempt, max_attempts, type(exc).__name__, exc, sleep_for)
            time.sleep(sleep_for)


def retry(max_attempts=3, delay_seconds=5, backoff=2.0, exceptions=(Exception,), logger=None):
    """Decorator that retries the wrapped callable when it raises one of ``exceptions``.

    :param max_attempts: total number of calls, including the first one.
    :param delay_seconds: sleep before the second attempt.
    :param backoff: multiplier applied to the sleep after every failed attempt.
    :param exceptions: exception class or tuple of classes that trigger a retry; anything
        else propagates immediately.
    :param logger: logger for the retry warnings (defaults to this module's logger).
    """
    _validate_policy(max_attempts, delay_seconds, backoff)
    exc_types = _normalize_exceptions(exceptions)

    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            return _execute(func, args, kwargs, int(max_attempts), delay_seconds, backoff,
                            exc_types, logger=logger)

        wrapper.retry_policy = {
            "max_attempts": int(max_attempts),
            "delay_seconds": delay_seconds,
            "backoff": backoff,
            "exceptions": exc_types,
        }
        return wrapper

    return decorator


def call_with_retry(func, *args, **kwargs):
    """Call ``func(*args, **kwargs)`` with retries.

    The policy is taken from reserved keyword arguments, which are *not* passed on to
    ``func``: ``retry_attempts`` (3), ``retry_delay`` (5), ``retry_backoff`` (2.0),
    ``retry_exceptions`` (``(Exception,)``), ``retry_logger``, ``retry_if`` (predicate on
    the raised exception; ``False`` stops retrying) and ``retry_jitter`` (fraction of the
    delay added at random, default 0).
    """
    max_attempts = int(kwargs.pop("retry_attempts", DEFAULT_MAX_ATTEMPTS))
    delay_seconds = kwargs.pop("retry_delay", DEFAULT_DELAY_SECONDS)
    backoff = kwargs.pop("retry_backoff", DEFAULT_BACKOFF)
    exc_types = _normalize_exceptions(kwargs.pop("retry_exceptions", (Exception,)))
    logger = kwargs.pop("retry_logger", None)
    retry_if = kwargs.pop("retry_if", None)
    jitter = kwargs.pop("retry_jitter", 0.0)
    return _execute(func, args, kwargs, max_attempts, delay_seconds, backoff, exc_types,
                    logger=logger, retry_if=retry_if, jitter=jitter)
