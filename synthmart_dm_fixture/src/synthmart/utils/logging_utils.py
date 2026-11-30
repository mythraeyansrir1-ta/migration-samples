import logging
import os
import sys

FMT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def get_logger(name="synthmart", level=None):
    level = level or os.getenv("SYNTH_LOG_LEVEL", "INFO")
    log = logging.getLogger(name)
    if not log.handlers:
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(logging.Formatter(FMT))
        log.addHandler(h)
    log.setLevel(level)
    log.propagate = False
    return log


def quiet_py4j():
    # py4j is very chatty at INFO
    logging.getLogger("py4j").setLevel(logging.WARN)


# def file_logger(path):
#     logging.basicConfig(filename=path, format=FMT)
