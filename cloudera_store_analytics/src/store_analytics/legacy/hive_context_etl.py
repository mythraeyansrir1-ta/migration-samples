"""
fact_returns rebuild through HiveContext (2.x DR path).

Before core/fact_returns_builder.py existed (release 3.0, RDE-1402) synth_core.fact_returns was
loaded by this script: one HiveContext session, one INSERT OVERWRITE per business date from
synth_stage.stg_returns joined to the dimensions.  The operations runbook still lists it as the
fallback when the Spark job cannot run ("Returns rebuild", step 4), so it is kept runnable on
the edge node::

    spark-submit --master yarn --queue root.synthmart.etl \\
        /opt/synthmart/store_analytics/src/store_analytics/legacy/hive_context_etl.py \\
        --start-date 2024-01-10 --end-date 2024-01-15 [--dry-run]

Differences to the current Spark job (Finance knows them, see known_defects_and_legacy.md):
  * no 90-day lookback for the original sale -- original_sale_dt comes from the txn id;
  * fraud suspicion is the 2020 rule (refund above 3x the original line, or no receipt);
  * FX from stg_fx_rates of the return date, no carry-forward.
"""
from __future__ import print_function

import argparse
import datetime
import logging
import sys

from pyspark import SparkConf, SparkContext
from pyspark.sql import HiveContext

from store_analytics.common.legacy_helpers import (
    build_partition_list,
    hive_session_settings,
    record_load_stats,
)

LOG = logging.getLogger("hive_context_etl")

APP_NAME = "synthmart-legacy-fact-returns"
NAMENODE = "hdfs://nameservice1"
TARGET_TABLE = "synth_core.fact_returns"
TARGET_LOCATION = NAMENODE + "/data/synthmart/warehouse/core/fact_returns"
SOURCE_TABLE = "synth_stage.stg_returns"
STATS_PATH = NAMENODE + "/data/synthmart/control/legacy_fact_returns"
UDF_JAR = NAMENODE + "/apps/synthmart/lib/synth-hive-udfs-1.8.2.jar"
UNKNOWN_SK = -1
FRAUD_REFUND_FACTOR = 3
MAX_DAYS_PER_RUN = 31

HIVE_SETTINGS = [
    "SET hive.exec.dynamic.partition=true",
    "SET hive.exec.dynamic.partition.mode=nonstrict",
    "SET hive.exec.max.dynamic.partitions=2000",
    "SET hive.auto.convert.join=true",
    "SET hive.mapjoin.smalltable.filesize=50000000",
    "SET parquet.compression=SNAPPY",
    "SET spark.sql.shuffle.partitions=200",
]

# FACT_RETURNS column order (sql/ddl/core/210_core_facts.hql); partition column return_dt last
INSERT_SQL = """
INSERT OVERWRITE TABLE {target} PARTITION (return_dt)
SELECT
    r.return_id,
    r.original_txn_id,
    COALESCE(orig.sale_dt,
             CASE WHEN r.original_txn_id RLIKE '^TS[0-9]{{4}}[0-9]{{8}}[0-9]{{5}}$'
                  THEN CONCAT(SUBSTR(r.original_txn_id, 7, 4), '-', SUBSTR(r.original_txn_id, 11, 2), '-',
                              SUBSTR(r.original_txn_id, 13, 2))
             END)                                                              AS original_sale_dt,
    r.channel,
    COALESCE(s.store_sk, {unknown_sk})                                         AS store_sk,
    r.store_id,
    COALESCE(p.product_sk, {unknown_sk})                                       AS product_sk,
    r.sku_id,
    COALESCE(c.customer_sk, {unknown_sk})                                      AS customer_sk,
    orig.loyalty_id,
    r.return_qty,
    r.refund_amt,
    CAST(ROUND(r.refund_amt * COALESCE(fx.rate, 1.0), 2) AS DECIMAL(18,2))     AS refund_amt_usd,
    r.return_reason_cd,
    CASE
        WHEN r.return_reason_cd IN ('DAMAGED', 'DEFECTIVE', 'NOT_AS_DESCRIBED') THEN 'QUALITY'
        WHEN r.return_reason_cd = 'WRONG_SIZE'                                  THEN 'FIT'
        WHEN r.return_reason_cd IN ('WRONG_ITEM', 'LATE_DELIVERY')              THEN 'FULFILLMENT'
        WHEN r.return_reason_cd = 'CHANGED_MIND'                                THEN 'PREFERENCE'
        WHEN r.return_reason_cd = 'NO_RECEIPT'                                  THEN 'POLICY'
        ELSE 'OTHER'
    END                                                                        AS return_reason_group,
    r.condition_cd,
    r.restock_flag,
    CASE WHEN orig.sale_dt IS NULL THEN NULL
         ELSE DATEDIFF(TO_DATE(r.return_ts), TO_DATE(orig.sale_dt))
    END                                                                        AS days_since_purchase,
    CASE
        WHEN r.return_reason_cd = 'NO_RECEIPT' AND r.refund_amt > 100           THEN TRUE
        WHEN orig.net_amt IS NOT NULL AND r.refund_amt > orig.net_amt * {fraud_factor} THEN TRUE
        ELSE FALSE
    END                                                                        AS is_fraud_suspect,
    CURRENT_TIMESTAMP()                                                        AS load_ts,
    r.return_dt
FROM {source} r
LEFT JOIN synth_core.dim_store s
       ON s.store_id = r.store_id
LEFT JOIN synth_core.v_product_current p
       ON p.sku_id = r.sku_id
LEFT JOIN (
    SELECT txn_id, sku_id, MAX(sale_dt) AS sale_dt, MAX(loyalty_id) AS loyalty_id, SUM(net_amt) AS net_amt
    FROM synth_core.fact_sales_line
    WHERE sale_dt BETWEEN '{lookback_start}' AND '{end_date}'
      AND NOT is_return
    GROUP BY txn_id, sku_id
) orig
       ON orig.txn_id = r.original_txn_id
      AND orig.sku_id = r.sku_id
LEFT JOIN synth_core.v_customer_current c
       ON c.loyalty_id = orig.loyalty_id
LEFT JOIN synth_stage.stg_fx_rates fx
       ON fx.rate_dt = r.return_dt
      AND fx.from_currency_cd = s.currency_cd
      AND fx.to_currency_cd = 'USD'
WHERE r.return_dt = '{business_date}'
"""

COUNT_SQL = "SELECT COUNT(*) AS n FROM {table} WHERE return_dt = '{business_date}'"
UNMATCHED_SQL = """
SELECT COUNT(*) AS n
FROM {target}
WHERE return_dt = '{business_date}' AND (store_sk = {unknown_sk} OR product_sk = {unknown_sk})
"""


def parse_args(argv):
    parser = argparse.ArgumentParser(description="Rebuild synth_core.fact_returns with HiveContext")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--lookback-days", type=int, default=120,
                        help="days of fact_sales_line searched for the original sale")
    parser.add_argument("--skip-stats", action="store_true")
    return parser.parse_args(argv)


def to_date(text):
    return datetime.datetime.strptime(text, "%Y-%m-%d").date()


def build_context():
    conf = (SparkConf().setAppName(APP_NAME)
            .set("spark.sql.hive.convertMetastoreParquet", "false")
            .set("spark.yarn.queue", "root.synthmart.etl"))
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    hc = HiveContext(sc)
    for statement in HIVE_SETTINGS + hive_session_settings("fact_returns"):
        hc.sql(statement)
    hc.sql("ADD JAR %s" % UDF_JAR)
    return sc, hc


def count_rows(hc, table, business_date):
    return hc.sql(COUNT_SQL.format(table=table, business_date=business_date)).collect()[0]["n"]


def load_day(hc, business_date, lookback_days, dry_run=False):
    """INSERT OVERWRITE one return_dt partition; returns a stats dict."""
    day = to_date(business_date)
    lookback_start = (day - datetime.timedelta(days=lookback_days)).strftime("%Y-%m-%d")
    source_rows = count_rows(hc, SOURCE_TABLE, business_date)
    stats = {"business_date": business_date, "source_rows": source_rows, "target_rows": 0, "unmatched_dims": 0}
    if source_rows == 0:
        LOG.warning("No rows in %s for %s - partition left untouched", SOURCE_TABLE, business_date)
        stats["skipped"] = True
        return stats
    sql = INSERT_SQL.format(target=TARGET_TABLE, source=SOURCE_TABLE, unknown_sk=UNKNOWN_SK,
                            fraud_factor=FRAUD_REFUND_FACTOR, lookback_start=lookback_start,
                            end_date=business_date, business_date=business_date)
    if dry_run:
        LOG.info("[dry-run] would run for %s:\n%s", business_date, sql)
        return stats
    hc.sql(sql)
    stats["target_rows"] = count_rows(hc, TARGET_TABLE, business_date)
    stats["unmatched_dims"] = hc.sql(UNMATCHED_SQL.format(target=TARGET_TABLE, business_date=business_date,
                                                          unknown_sk=UNKNOWN_SK)).collect()[0]["n"]
    if stats["target_rows"] != source_rows:
        # a return line matching two original lines of the same SKU duplicates; seen on BOGO receipts
        LOG.warning("%s: %d staged returns produced %d fact rows", business_date, source_rows, stats["target_rows"])
    return stats


def refresh_target(hc, partitions):
    for business_date in partitions:
        hc.sql("ALTER TABLE {t} PARTITION (return_dt='{d}') SET LOCATION '{loc}/return_dt={d}'".format(
            t=TARGET_TABLE, d=business_date, loc=TARGET_LOCATION))
    hc.sql("REFRESH TABLE %s" % TARGET_TABLE)


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args(argv if argv is not None else sys.argv[1:])
    start, end = to_date(args.start_date), to_date(args.end_date)
    if end < start:
        LOG.error("--end-date before --start-date")
        return 2
    if (end - start).days + 1 > MAX_DAYS_PER_RUN:
        LOG.error("at most %d days per run (the HiveContext job runs out of driver memory beyond that)",
                  MAX_DAYS_PER_RUN)
        return 2
    partitions = build_partition_list(start, end)
    sc, hc = build_context()
    all_stats = []
    exit_code = 0
    try:
        for business_date in partitions:
            try:
                stats = load_day(hc, business_date, args.lookback_days, dry_run=args.dry_run)
            except Exception as exc:  # keep going, the operator reruns single days
                LOG.exception("Load of %s failed: %s", business_date, exc)
                stats = {"business_date": business_date, "error": str(exc)}
                exit_code = 1
            LOG.info("fact_returns %s: %s", business_date, stats)
            all_stats.append(stats)
        if not args.dry_run:
            refresh_target(hc, [s["business_date"] for s in all_stats if s.get("target_rows")])
        if not args.skip_stats:
            record_load_stats(sc, STATS_PATH, APP_NAME, all_stats)
    finally:
        sc.stop()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
