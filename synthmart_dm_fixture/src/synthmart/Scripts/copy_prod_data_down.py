"""One-off: copy prod partitions down to the dev tables so dev runs on realistic volumes.

The prod snapshot is exported by the platform team as parquet under PROD_EXPORT_ROOT
(same folder layout as the warehouse). We INSERT OVERWRITE one partition at a time into
the dev table of the same name and then invalidate Impala metadata.

Usage:
    python src/synthmart/Scripts/copy_prod_data_down.py --period 202507 --tables core_monthly_balances
"""
import os, sys, time
import argparse

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import invalidate_impala
from lakeio.get_schema import get_schema, get_partition_columns
from synthmart.data_engineering.utils import month_end_list


# Creating variables
PROD_EXPORT_ROOT = "hdfs://synthns/data/prod_export/warehouse"
COPY_TABLES = {
    # short name -> qualified dev table
    "core_monthly_balances": "SYNTH_CORE.core_monthly_balances",
    "core_txn_monthly": "SYNTH_CORE.core_txn_monthly",
}
MAX_PERIODS = 6
ALLOWED_ENVS = ["dev", "sit"]      # never run this against prod

# periods copied for the 2025 model refresh
# PERIODS = ["202501", "202502", "202503", "202504", "202505", "202506"]


def export_path(qualified, period):
    db, tbl = qualified.split(".")
    return PROD_EXPORT_ROOT + "/" + db.lower() + ".db/" + tbl + "/period=" + period


def existing_partitions(spark: SparkSession, qualified: str) -> list:
    rows = spark.sql(f"SHOW PARTITIONS {qualified}").take(1000)
    return [r[0] for r in rows]


def copy_partition(spark: SparkSession, qualified: str, period: str, dry_run: bool) -> None:
    cols = [f.name for f in get_schema(qualified, include_partitions=False).fields]
    pcol = get_partition_columns(qualified)[0]
    src = export_path(qualified, period)
    stmt = (f"INSERT OVERWRITE TABLE {qualified} PARTITION ({pcol}='{period}') "
            f"SELECT {', '.join(cols)} FROM parquet.`{src}`")
    if dry_run:
        print("DRY_RUN:", stmt)
        return
    spark.sql(stmt)
    n = spark.table(qualified).where(F.col(pcol) == period).count()
    print(qualified, period, "rows copied:", n)


def check_columns(spark: SparkSession, qualified: str, period: str) -> list:
    """Compares the export's columns with the catalog schema of the dev table.

    Args:
        spark (SparkSession): Active session.
        qualified (str): Dev table name.
        period (str): yyyymm.

    Returns:
        list: catalog columns missing from the export (empty when it matches).
    """
    expected = [f.name for f in get_schema(qualified, include_partitions=False).fields]
    try:
        got = set(spark.read.parquet(export_path(qualified, period)).schema.names)
    except Exception as e:
        print("cannot read export for", qualified, period, str(e)[:120])
        return expected
    missing = [c for c in expected if c not in got]
    if missing:
        print("export for", qualified, period, "is missing", missing)
    return missing


def summary(results: dict) -> None:
    # results: table -> list of (period, status)
    for tbl, rows in results.items():
        ok = sum(1 for _, s in rows if s == "ok")
        print("%-40s %d/%d partitions copied" % (tbl, ok, len(rows)))


def main(spark: SparkSession, period: str = "202507", n_periods: int = 1, tables: list = None):
    env = os.getenv("SQL_ENVIRONMENT", "dev")
    if env not in ALLOWED_ENVS:
        raise SystemExit("copy_prod_data_down refuses to run in %s" % env)
    dry_run = os.getenv("DRY_RUN", "1") != "0"

    # dynamic partition inserts need nonstrict mode on this cluster
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")

    tables = tables or list(COPY_TABLES)
    periods = month_end_list(period, min(n_periods, MAX_PERIODS))
    results = {}
    for short in tables:
        qualified = COPY_TABLES[short]
        have = existing_partitions(spark, qualified)
        print(qualified, "dev partitions before:", len(have))
        results[qualified] = []
        for p in periods:
            if not dry_run and check_columns(spark, qualified, p):
                results[qualified].append((p, "skipped"))
                continue
            copy_partition(spark, qualified, p, dry_run)
            results[qualified].append((p, "ok"))
        invalidate_impala(qualified, env)
    summary(results)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--period", default="202507")
    ap.add_argument("--n_periods", type=int, default=1)
    ap.add_argument("--tables", nargs="*", default=None, help="short names from COPY_TABLES")
    a = ap.parse_args()
    spark = generate_spark_instance(total_memory=60, total_vcpu=4, app_name="copy_prod_data_down")
    main(spark, a.period, a.n_periods, a.tables)
    spark.stop()
