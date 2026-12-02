import os
import math

from pyspark.sql import SparkSession


# Rough sizing table used by the platform team (synthetic values)
_MEMORY_PER_CORE_GB = 8
_MAX_EXECUTORS = 40


def _executor_layout(total_memory, total_vcpu):
    # Creating variables
    cores_per_executor = max(1, min(int(total_vcpu), 4))
    executors = max(1, int(math.ceil(float(total_vcpu) / cores_per_executor)))
    executors = min(executors, _MAX_EXECUTORS)
    mem_per_executor = max(2, int(float(total_memory) / executors))
    return executors, cores_per_executor, mem_per_executor


def generate_spark_instance(total_memory=40, total_vcpu=4, app_name=None, pyarrow=False):
    """Builds a Hive-enabled SparkSession sized from memory and vCPU budgets.

    Args:
        total_memory (int): Total executor memory budget in GB.
        total_vcpu (int): Total executor vCPU budget.
        app_name (str): Optional application name shown in the YARN UI.
        pyarrow (bool): Enable Arrow for toPandas()/createDataFrame(pandas).

    Returns:
        SparkSession: A session with Hive support enabled.
    """
    executors, cores, mem = _executor_layout(total_memory, total_vcpu)
    app_name = app_name or os.getenv("SYNTH_APP_NAME", "synthmart-job")
    print("Spark sizing -> executors=%s cores=%s mem=%sg" % (executors, cores, mem))
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.executor.instances", str(executors))
        .config("spark.executor.cores", str(cores))
        .config("spark.executor.memory", "%sg" % mem)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .enableHiveSupport()
        .getOrCreate()
    )
    if pyarrow:
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    return spark
