"""A miniature, fully local version of the raw -> stage flow.

Uses the shared helpers exactly as the ingestion jobs do, but on fixture files
and without a Hive metastore (insert_overwrite runs in dry-run mode).
"""

import os

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from synthmart.common import dq_checks as dq  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.common.dataframe_utils import add_ingest_columns, cast_to_catalog, dedupe_latest  # noqa: E402
from synthmart.common.hive_utils import insert_overwrite  # noqa: E402
from synthmart.common.rdd_helpers import parse_text_rdd, split_good_bad  # noqa: E402
from synthmart.common.schemas import DELIMITERS, TRANSACTIONS_RAW_SCHEMA  # noqa: E402
from synthmart.common.udfs import mask_email_udf  # noqa: E402


def test_transactions_raw_to_stage(spark, fixtures_dir, run_date):
    path = os.path.join(fixtures_dir, "common", "transactions_sample.psv")
    good, bad = split_good_bad(parse_text_rdd(spark.sparkContext, path, DELIMITERS[tn.RAW_TRANSACTIONS],
                                              len(TRANSACTIONS_RAW_SCHEMA.names)))
    raw = spark.createDataFrame(good, TRANSACTIONS_RAW_SCHEMA)
    staged = (dedupe_latest(cast_to_catalog(raw, tn.STG_TRANSACTIONS), ["txn_id"], "txn_ts")
              .withColumn("merchant_id", F.expr("nullif(merchant_id, '')"))
              .withColumn("txn_date", F.date_format("txn_ts", "yyyy-MM-dd"))
              .withColumn("batch_id", F.lit("b01")))
    staged = add_ingest_columns(staged)

    out = insert_overwrite(spark, staged, tn.STG_TRANSACTIONS, dry_run=True)
    assert out.columns == column_names(tn.STG_TRANSACTIONS)
    assert bad.count() == 1
    assert out.count() == 4  # 5 parsed rows, one duplicate txn_id removed
    assert sorted(r.txn_date for r in out.select("txn_date").distinct().collect()) == [
        "2024-03-30", run_date]

    results = dq.evaluate_rules(out, [dq.not_null("txn_id"), dq.unique("txn_id"), dq.not_null("merchant_id")])
    assert dq.overall_status(results, warn_only=("not_null_merchant_id",)) == "WARN"


def test_customers_json_masks_email(spark, fixtures_dir):
    raw = spark.read.json(os.path.join(fixtures_dir, "common", "customers_sample.jsonl"))
    out = raw.select("customer_id", mask_email_udf("email").alias("email_masked"),
                     F.col("address.region").alias("region"))
    rows = {r.customer_id: r for r in out.collect()}
    assert rows["C0002"].email_masked == "c***@example.com"
    assert rows["C0003"].email_masked is None
    assert rows["C0001"].region == "NORTH"
