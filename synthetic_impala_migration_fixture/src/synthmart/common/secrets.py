"""Secret lookup.

Secrets are read from environment variables populated by the scheduler.
Every default is the literal placeholder CHANGE_ME so that nothing in this
repository can authenticate against a real system.
"""

import os

PLACEHOLDER = "CHANGE_ME"


def get_secret(name, default=PLACEHOLDER):
    return os.environ.get(name, default)


def is_placeholder(value):
    return value is None or value == "" or value.startswith(PLACEHOLDER)


def require_secret(name):
    value = get_secret(name)
    if is_placeholder(value):
        raise RuntimeError("secret %s is not configured (still %s)" % (name, PLACEHOLDER))
    return value
