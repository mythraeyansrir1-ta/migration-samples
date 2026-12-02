from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.Utils.Spark_session import launch_spark

# memory = 1000, vcpu = 100 (see spark_model_config)


def session_init():

    instance = spark_model_config()

    spark = launch_spark(instance.memory, instance.vcpu)

    return spark
