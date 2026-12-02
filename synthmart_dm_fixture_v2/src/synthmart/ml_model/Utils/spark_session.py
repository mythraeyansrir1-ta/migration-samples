from pyspark.sql import SparkSession


def launch_spark(memory, vcpu, app_name="synthmart-ml"):
    # Creating variables
    executor_mem = "%sg" % max(4, int(memory) // max(1, int(vcpu)))
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.executor.memory", executor_mem)
        .config("spark.kryoserializer.buffer.max", "512m")
        .enableHiveSupport()
        .getOrCreate()
    )
    return spark
