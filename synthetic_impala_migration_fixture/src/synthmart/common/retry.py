"""Small retry decorator for flaky metastore / filesystem calls."""

import functools
import time


def retry(times=3, delay_seconds=5.0, exceptions=(Exception,), sleep=time.sleep):
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            attempt = 0
            while True:
                attempt += 1
                try:
                    return func(*args, **kwargs)
                except exceptions:
                    if attempt >= times:
                        raise
                    sleep(delay_seconds * attempt)
        return wrapper
    return decorator
