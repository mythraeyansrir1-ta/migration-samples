"""Pull merchant and product reference data from the operational database into the landing zone.

The extracts are written as text so the synth_raw external tables (and the HiveQL in
sql/staging/stg_reference_load.hql) can pick them up.
"""

from minimart.common.settings import JDBC_DRIVERS, JDBC_URLS, get_secret, landing_path
from minimart.common.spark_utils import get_spark
from minimart.common.sql_io import job_args, run_job

JOB_NAME = "jdbc_pull_reference"
INPUTS = ["jdbc:ops/public.merchants", "jdbc:ops/public.products"]
OUTPUTS = ["/data/landing/merchant_ref", "/data/landing/product_ref"]

OPS_USER_FALLBACK = "svc_mini_reader"
OPS_PASSWORD_FALLBACK = "CHANGE_ME_ops_2019!"

MERCHANT_QUERY = "(SELECT merchant_cd, merchant_name, mcc, city, region FROM public.merchants) m"
PRODUCT_QUERY = ("(SELECT product_cd, product_name, family, apr, fee, "
                 "CASE WHEN active THEN 'Y' ELSE 'N' END AS active_flag FROM public.products) p")


def ops_connection_props():
    return {
        "user": get_secret("MINI_OPS_DB_USER", OPS_USER_FALLBACK),
        "password": get_secret("MINI_OPS_DB_PASSWORD", OPS_PASSWORD_FALLBACK),
        "driver": JDBC_DRIVERS["ops"],
        "fetchsize": "2000",
    }


def extract_targets():
    return {"merchant_ref": (MERCHANT_QUERY, "\t", False), "product_ref": (PRODUCT_QUERY, ",", True)}


def run(spark, run_dt, dry_run=False):
    props = ops_connection_props()
    total = 0
    for feed, (query, sep, header) in extract_targets().items():
        df = spark.read.jdbc(JDBC_URLS["ops"], query, properties=props)
        target = landing_path(feed)
        if not dry_run:
            (df.coalesce(1).write.mode("overwrite")
               .option("sep", sep).option("header", str(header).lower()).option("quoteAll", str(header).lower())
               .csv(target))
            total += df.count()
    return total


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
