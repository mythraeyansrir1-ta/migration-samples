#####################################################################
# run_all_iq.py - loads every IQ table in dependency order
#
# Scheduled nightly after the ml scoring / insights jobs. Every job gets the same
# SparkSession; a failed job is retried RETRIES times, then the run either stops
# (default) or carries on with --continue-on-error.
#
# typical call from the scheduler wrapper:
#   spark-submit --master yarn --deploy-mode cluster src/synthmart/iq_pipelines/run_all_iq.py --env prod
#####################################################################
import os, sys, time
import argparse
import datetime
import json
import traceback

from sparkprofile.create_spark_instance import generate_spark_instance

# builders (write SYNTH_MART tables that the loaders below read)
from synthmart.iq_pipelines.build_customer_summary import main as build_customer_summary_main
from synthmart.iq_pipelines.build_rm_book import main as build_rm_book_main
from synthmart.iq_pipelines.build_portfolio_snapshot import main as build_portfolio_snapshot_main

# loaders
from synthmart.iq_pipelines.run_customer_summary import main as run_customer_summary_main
from synthmart.iq_pipelines.run_portfolio_snapshot import main as run_portfolio_snapshot_main
from synthmart.iq_pipelines.run_rm_book import main as run_rm_book_main
from synthmart.iq_pipelines.run_attrition_scores import main as run_attrition_scores_main
from synthmart.iq_pipelines.run_nbs_recommendations import main as run_nbs_recommendations_main
from synthmart.iq_pipelines.run_channel_pref_commercial import main as run_channel_pref_commercial_main
from synthmart.iq_pipelines.run_channel_pref_consumer import main as run_channel_pref_consumer_main
from synthmart.iq_pipelines.run_insights_feed import main as run_insights_feed_main
from synthmart.iq_pipelines.run_product_penetration import main as run_product_penetration_main
from synthmart.iq_pipelines.run_deposit_trends import main as run_deposit_trends_main
from synthmart.iq_pipelines.run_credit_exposure import main as run_credit_exposure_main
from synthmart.iq_pipelines.run_revenue_attribution import main as run_revenue_attribution_main
from synthmart.iq_pipelines.run_shap_explanations import main as run_shap_explanations_main
from synthmart.iq_pipelines.run_greenprint_extract import main as run_greenprint_extract_main
from synthmart.iq_pipelines.run_score_history import main as run_score_history_main
from synthmart.iq_pipelines.run_model_metrics import main as run_model_metrics_main
from synthmart.iq_pipelines.run_psi_csi import main as run_psi_csi_main
from synthmart.iq_pipelines.run_job_runs_audit import main as run_job_runs_audit_main
from synthmart.iq_pipelines.run_reconciliation_report import main as run_reconciliation_report_main
from synthmart.iq_pipelines.run_customer_360_extract import main as run_customer_360_extract_main
from synthmart.iq_pipelines.run_daily_balances_extract import main as run_daily_balances_extract_main
from synthmart.data_engineering.utils import get_most_recent_business_date, period_from_date


# Creating variables
RETRIES = 2
RETRY_SLEEP_SECONDS = 60
LOG_DIR_DEFAULT = "logs/iq"

# (name, function, needs) - needs: which run-level arguments the job takes
#   'bd'     -> business_date positional/keyword
#   'period' -> period
#   None     -> main(spark) only
JOBS = [
    ("build_customer_summary", build_customer_summary_main, "bd"),
    ("build_rm_book", build_rm_book_main, "bd"),
    ("build_portfolio_snapshot", build_portfolio_snapshot_main, "bd"),
    ("run_customer_summary", run_customer_summary_main, "bd"),
    ("run_portfolio_snapshot", run_portfolio_snapshot_main, None),
    ("run_rm_book", run_rm_book_main, "bd"),
    ("run_attrition_scores", run_attrition_scores_main, None),
    ("run_score_history", run_score_history_main, None),
    ("run_shap_explanations", run_shap_explanations_main, None),
    ("run_nbs_recommendations", run_nbs_recommendations_main, None),
    ("run_channel_pref_commercial", run_channel_pref_commercial_main, None),
    ("run_channel_pref_consumer", run_channel_pref_consumer_main, "period"),
    ("run_insights_feed", run_insights_feed_main, "bd"),
    ("run_product_penetration", run_product_penetration_main, "period"),
    ("run_deposit_trends", run_deposit_trends_main, "bd"),
    ("run_credit_exposure", run_credit_exposure_main, "period"),
    ("run_revenue_attribution", run_revenue_attribution_main, "period"),
    ("run_greenprint_extract", run_greenprint_extract_main, "bd"),
    ("run_customer_360_extract", run_customer_360_extract_main, "bd"),
    ("run_daily_balances_extract", run_daily_balances_extract_main, "bd"),
    ("run_model_metrics", run_model_metrics_main, None),
    ("run_psi_csi", run_psi_csi_main, "period"),
    ("run_reconciliation_report", run_reconciliation_report_main, "bd"),
    ("run_job_runs_audit", run_job_runs_audit_main, None),
]

# jobs that may fail without stopping the run (nice-to-have screens)
OPTIONAL_JOBS = {"run_greenprint_extract", "run_psi_csi", "run_model_metrics", "run_job_runs_audit"}

# jobs paused while the app team rebuilds the screen
# PAUSED = {"run_revenue_attribution"}
PAUSED = set()


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Run all IQ loads in order")
    p.add_argument("--env", default=os.getenv("SQL_ENVIRONMENT", "dev"), help="dev or prod SQL Server")
    p.add_argument("--business-date", default=None, help="yyyy-mm-dd; latest business date when omitted")
    p.add_argument("--only", default=None, help="comma separated job names to run")
    p.add_argument("--skip", default=None, help="comma separated job names to skip")
    p.add_argument("--from-job", default=None, help="restart the list from this job")
    p.add_argument("--continue-on-error", action="store_true", help="keep going after a failed job")
    p.add_argument("--log-dir", default=LOG_DIR_DEFAULT,
                   help="local folder for the json run log (not an hdfs:// path, the driver writes it)")
    p.add_argument("--memory", type=int, default=300, help="total executor memory GB")
    p.add_argument("--vcpu", type=int, default=20, help="total executor vcpu")
    return p.parse_args(argv)


def select_jobs(only=None, skip=None, from_job=None):
    names = [j[0] for j in JOBS]
    jobs = list(JOBS)
    if from_job:
        if from_job not in names:
            raise ValueError("unknown job %s" % from_job)
        jobs = jobs[names.index(from_job):]
    if only:
        wanted = set(x.strip() for x in only.split(",") if x.strip())
        unknown = wanted - set(names)
        if unknown:
            raise ValueError("unknown jobs: %s" % sorted(unknown))
        jobs = [j for j in jobs if j[0] in wanted]
    if skip:
        skipped = set(x.strip() for x in skip.split(","))
        jobs = [j for j in jobs if j[0] not in skipped]
    jobs = [j for j in jobs if j[0] not in PAUSED]
    return jobs


def upstream_ready(spark, business_date, period):
    """Checks that the upstream mart tables have data for the run before loading IQ.

    Args:
        spark (SparkSession): Active session.
        business_date (str): yyyy-mm-dd.
        period (str): yyyymm.

    Returns:
        dict: table -> True/False.
    """
    from synthmart.iq_pipelines.schema_constants import (
        MART_ATTRITION_SCORES, MART_INSIGHTS_FEED, MART_NBS_RECOMMENDATIONS, MART_CREDIT_EXPOSURE,
    )
    import pyspark.sql.functions as F

    checks = [
        (MART_ATTRITION_SCORES, "run_date", None),
        (MART_NBS_RECOMMENDATIONS, "run_date", None),
        (MART_INSIGHTS_FEED, "business_date", business_date),
        (MART_CREDIT_EXPOSURE, "period", period),
    ]
    status = {}
    for tbl, col, val in checks:
        try:
            df = spark.table(tbl)
            if val is not None:
                df = df.where(F.col(col) == val)
            status[tbl] = len(df.take(1)) > 0
        except Exception as e:
            print("upstream check failed for", tbl, str(e)[:150])
            status[tbl] = False
    print("upstream ready:", status)
    return status


def print_plan(jobs, business_date, period):
    # what would run, in order, with the argument each job gets
    print("plan for", business_date, "/", period)
    for i, (name, _fn, needs) in enumerate(jobs, 1):
        arg = {"bd": business_date, "period": period}.get(needs, "-")
        flag = " (optional)" if name in OPTIONAL_JOBS else ""
        print("%2d. %-32s %s%s" % (i, name, arg, flag))


def call_job(spark, fn, needs, business_date, period):
    if needs == "bd":
        return fn(spark, business_date)
    if needs == "period":
        return fn(spark, period)
    return fn(spark)


def run_with_retry(spark, name, fn, needs, business_date, period, retries=RETRIES):
    attempt = 0
    last_err = None
    while attempt <= retries:
        attempt += 1
        t0 = time.time()
        try:
            print("=" * 80)
            print("START %s (attempt %d) %s" % (name, attempt, datetime.datetime.now().isoformat()))
            call_job(spark, fn, needs, business_date, period)
            secs = time.time() - t0
            print("OK    %s in %.1fs" % (name, secs))
            return {"job": name, "status": "OK", "attempts": attempt, "seconds": round(secs, 1)}
        except AssertionError as e:
            # data checks failing will not fix themselves on retry
            secs = time.time() - t0
            print("CHECK FAILED %s: %s" % (name, e))
            return {"job": name, "status": "CHECK_FAILED", "attempts": attempt, "seconds": round(secs, 1),
                    "error": str(e)[:500]}
        except Exception as e:
            last_err = e
            traceback.print_exc()
            print("FAIL  %s attempt %d: %s" % (name, attempt, str(e)[:300]))
            if attempt <= retries:
                print("sleeping %ss before retry" % RETRY_SLEEP_SECONDS)
                time.sleep(RETRY_SLEEP_SECONDS)
    return {"job": name, "status": "FAILED", "attempts": attempt, "seconds": None,
            "error": str(last_err)[:500]}


def write_run_log(results, log_dir, business_date, environment):
    if not os.path.isdir(log_dir):
        os.makedirs(log_dir)
    fname = os.path.join(log_dir, "iq_run_%s_%s.json" % (business_date, datetime.datetime.now().strftime("%H%M%S")))
    with open(fname, "w") as fh:
        json.dump({"business_date": business_date, "environment": environment, "results": results}, fh, indent=2)
    print("run log:", fname)
    return fname


def notify(results, business_date, environment):
    """Prints the notification that the scheduler wrapper mails out.

    The wrapper picks up lines starting with NOTIFY: from the driver log; this job
    never sends mail itself.

    Args:
        results (list): Per-job result dicts.
        business_date (str): yyyy-mm-dd.
        environment (str): dev / prod.
    """
    failed = [r for r in results if r["status"] != "OK"]
    level = "OK" if not failed else ("WARN" if all(r["job"] in OPTIONAL_JOBS for r in failed) else "FAIL")
    print("NOTIFY: [IQ %s] %s %s - %d/%d jobs ok" % (environment, business_date, level,
                                                     len(results) - len(failed), len(results)))
    for r in failed:
        print("NOTIFY:   %s %s %s" % (r["job"], r["status"], r.get("error", "")[:200]))
    return level


def slowest(results, n=5):
    # the five slowest jobs, to keep an eye on the run window
    timed_jobs = [r for r in results if r.get("seconds") is not None]
    timed_jobs.sort(key=lambda r: r["seconds"], reverse=True)
    for r in timed_jobs[:n]:
        print("slow: %-32s %8.1fs" % (r["job"], r["seconds"]))
    return timed_jobs[:n]


def print_summary(results):
    print("\n%-32s %-13s %8s %9s" % ("job", "status", "attempts", "seconds"))
    for r in results:
        print("%-32s %-13s %8s %9s" % (r["job"], r["status"], r["attempts"], r["seconds"]))
    failed = [r["job"] for r in results if r["status"] != "OK"]
    print("failed:", failed if failed else "none")
    return failed


def main(spark, business_date=None, environment=None, only=None, skip=None, from_job=None,
         continue_on_error=False, log_dir=LOG_DIR_DEFAULT):
    environment = environment or os.getenv("SQL_ENVIRONMENT", "dev")
    os.environ["SQL_ENVIRONMENT"] = environment       # the run_* jobs read it from the env

    business_date = business_date or get_most_recent_business_date(spark)
    period = period_from_date(business_date)
    print("IQ run for", business_date, "period", period, "env", environment)

    jobs = select_jobs(only, skip, from_job)
    print_plan(jobs, business_date, period)

    ready = upstream_ready(spark, business_date, period)
    if not all(ready.values()):
        # scoring/insights late again - the loaders would fail their checks anyway
        print("WARNING: upstream not ready:", [k for k, v in ready.items() if not v])
        if not continue_on_error:
            print("use --continue-on-error to load the IQ tables that are ready")
            return 2

    t_all = time.time()
    results = []
    for name, fn, needs in jobs:
        res = run_with_retry(spark, name, fn, needs, business_date, period)
        results.append(res)
        if res["status"] != "OK" and name not in OPTIONAL_JOBS and not continue_on_error:
            print("stopping the run after", name)
            break

    print("total %.1f min" % ((time.time() - t_all) / 60.0))
    failed = print_summary(results)
    slowest(results)
    notify(results, business_date, environment)
    write_run_log(results, log_dir, business_date, environment)

    # old behaviour: always exit 0 so the scheduler did not page anyone
    # return 0
    return 1 if [f for f in failed if f not in OPTIONAL_JOBS] else 0


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=args.memory, total_vcpu=args.vcpu, app_name="run_all_iq")
    rc = main(spark, args.business_date, args.env, args.only, args.skip, args.from_job,
              args.continue_on_error, args.log_dir)
    spark.stop()
    sys.exit(rc)
