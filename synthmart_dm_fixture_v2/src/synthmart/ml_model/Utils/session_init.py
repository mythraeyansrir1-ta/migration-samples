from synthmart.ml_model import config
from synthmart.ml_model.Utils.spark_session import launch_spark


def session_init():
    return launch_spark(config.memory, config.vcpu)
