import logging
def logger_for(name):
    logger=logging.getLogger(name)
    if not logger.handlers:
        handler=logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger.addHandler(handler)
    return logger
