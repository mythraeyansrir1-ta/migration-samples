#!/usr/bin/env python
# coding: utf-8

# Registers the training parquet (train.parquet of the model dataset) as a Hive table so the
# monitoring job can use it as the drift reference (synth_mart.cust_retention_traindata).
# Top level script, run once after every retrain.

import os
import sys

from sparkprofile.create_spark_instance import generate_spark_instance
from hive_apply import apply_hive
from lakeio.config import get_config
from lakeio.IO import write_hive_table_external
from lakeio.schema import create_schema_dict, write_schema_from_df

schema = "synthmart.retention_model"
data_mart_name = "SYNTH_MART"
data_date = "2025-08-01"

spark = generate_spark_instance(100, 5)

train = spark.read.parquet("/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_model_dataset_" + data_date
                           + "/train.parquet")
print(train.count(), len(train.columns))
train.printSchema()
train.groupBy("label").count().show()

location = "/tables/" + data_mart_name + "/cust_retention_traindata"
schema_dict = create_schema_dict(train, 'synth_mart', 'cust_retention_traindata', location, partitions=None,
                                 comment="Retention model training reference (train.parquet " + data_date + ")")

# trainschema.yml lives next to this file in the package
schema_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "trainschema.yml")
write_schema_from_df(schema_dict, schema_path)

schema_config = get_config(schema, "trainschema.yml")
apply_hive(schema_config, 'prod')

write_hive_table_external(train, 'synth_mart', 'cust_retention_traindata', [], mode='overwrite')
print("synth_mart.cust_retention_traindata loaded from", data_date)

# test set twin, not needed for monitoring
# test = spark.read.parquet("/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_model_dataset_" + data_date
#                           + "/test.parquet")
# location = "/tables/" + data_mart_name + "/cust_retention_testdata"
# schema_dict = create_schema_dict(test, 'synth_mart', 'cust_retention_testdata', location, partitions=None,
#                                  comment="Retention model test reference")
# schema_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "testschema.yml")
# write_schema_from_df(schema_dict, schema_path)
# schema_config = get_config(schema, "testschema.yml")
# apply_hive(schema_config, 'prod')
# write_hive_table_external(test, 'synth_mart', 'cust_retention_testdata', [], mode='overwrite')

spark.stop()
