from pyspark.sql import SparkSession


def launch_spark(total_memory, total_vcpu):
    """Builds the ad hoc SparkSession used by the retention model notebooks and jobs.

    Args:
        total_memory (int): total executor memory budget in GB
        total_vcpu (int): total executor vcpu budget

    Returns:
        SparkSession
    """
    cores_per_executor = 5
    max_executors = total_vcpu // 5
    mem_per_executor = int(total_memory * 0.8 / max_executors)
    overhead = max(int(mem_per_executor * 0.15), 4)

    print("executors: " + str(max_executors) + " memory: " + str(mem_per_executor) + "g overhead: " + str(overhead) + "g")

    spark = (
        SparkSession.builder.appName("ad_hoc_run")
        .config("spark.sql.shuffle.partitions", str(max_executors * 5 * 2))
        .config("spark.dynamicAllocation.enabled", "true")
        .config("spark.dynamicAllocation.minExecutors", str(max_executors))
        .config("spark.dynamicAllocation.initialExecutors", str(max_executors))
        .config("spark.dynamicAllocation.maxExecutors", str(max_executors))
        .config("spark.executor.cores", str(cores_per_executor))
        .config("spark.executor.memory", str(mem_per_executor) + "g")
        .config("spark.executor.memoryOverhead", str(overhead) + "g")
        .config("spark.driver.memory", "32g")
        .config("spark.driver.maxResultSize", "4g")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryoserializer.buffer.max", "512m")
        # broadcast disabled because Hive table statistics are inaccurate (small tables look huge and the
        # other way round); the builders broadcast product_hier explicitly where it matters
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.broadcastTimeout", "36000")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.parquet.mergeSchema", "false")
        .config("spark.hadoop.parquet.enable.summary-metadata", "false")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .config("spark.sql.hive.convertMetastoreParquet", "false")
        .config("spark.network.timeout", "600s")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.shuffle.compress", "true")
        .config("spark.shuffle.spill.compress", "true")
        .config("spark.sql.files.maxPartitionBytes", "256MB")
        .enableHiveSupport()
        .getOrCreate()
    )

    return spark


if __name__ == "__main__":
    spark = launch_spark(100, 10)
    print(spark.version)
