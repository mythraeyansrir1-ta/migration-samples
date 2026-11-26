"""Logging helpers. Jobs log to stderr; YARN collects it into the container logs."""

import logging
import sys

_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"


def get_logger(name, level=logging.INFO):
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter(_FORMAT))
        logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    return logger


def quiet_py4j(spark=None):
    """Reduce py4j and Spark driver chatter."""
    logging.getLogger("py4j").setLevel(logging.WARN)
    if spark is not None:
        spark.sparkContext.setLogLevel("WARN")
