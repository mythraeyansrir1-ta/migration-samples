import os, sys, time
import argparse
import traceback

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.channel_model_commercial.config import cfg, MEMORY, VCPU
from synthmart.channel_model_commercial import build_features, eda_checks, train, score


# monthly driver for the commercial channel model: features -> (eda) -> (train) -> score
# training only runs in the quarter-end months unless --train is passed

TRAIN_MONTHS = ("03", "06", "09", "12")
STEPS = ["features", "eda", "train", "score"]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Commercial channel preference monthly run")
    p.add_argument("--run-date", default=cfg.run_date, help="run date yyyy-mm-dd")
    p.add_argument("--period", default=cfg.period, help="period yyyymm")
    p.add_argument("--train", action="store_true", help="force a retrain (normally quarter end only)")
    p.add_argument("--tune", action="store_true", help="run the grid search when training")
    p.add_argument("--skip", nargs="*", default=[], choices=STEPS, help="steps to skip")
    p.add_argument("--queue", default="synth_ml",
                   help="YARN queue; when launched with spark-submit pass --queue there instead")
    return p.parse_args(argv)


def should_train(period, force=False):
    return force or period[4:] in TRAIN_MONTHS


def run_step(name, fn, *args, **kwargs):
    t0 = time.time()
    print("=" * 20, name, "=" * 20)
    try:
        res = fn(*args, **kwargs)
        print("step %s ok in %.1fs" % (name, time.time() - t0))
        return True, res
    except Exception:
        traceback.print_exc()
        print("step %s FAILED after %.1fs" % (name, time.time() - t0))
        return False, None


def main(spark, args):
    # scoring is broadcast-join heavy on the small rm table, the default threshold was too low
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))
    status = {}

    if "features" not in args.skip:
        ok, _ = run_step("features", build_features.main, spark, args.run_date, args.period)
        status["features"] = ok
        if not ok:
            return status

    if "eda" not in args.skip:
        feat = spark.table(cfg.feature_table).where("period = '%s'" % args.period)
        status["eda"], _ = run_step("eda", eda_checks.run_all, feat)

    if "train" not in args.skip and should_train(args.period, args.train):
        status["train"], _ = run_step("train", train.main, spark, None, args.tune)
    else:
        print("no training this month (%s)" % args.period)

    if "score" not in args.skip:
        status["score"], _ = run_step("score", score.main, spark, args.period)

    return status


def print_status(status):
    print("-" * 50)
    for k in STEPS:
        if k in status:
            print("%-10s %s" % (k, "OK" if status[k] else "FAILED"))
    print("-" * 50)


def write_status_file(status, period, out_dir="output/channel_comm"):
    # the scheduler checks this file instead of the exit code (old Oozie habit)
    if not os.path.exists(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "status_" + period + ".txt")
    with open(path, "w") as fh:
        for k, v in status.items():
            fh.write("%s=%s\n" % (k, "OK" if v else "FAILED"))
    return path


# months that were rerun by hand after the CRM outage
# RERUN = [("2025-02-23", "202502"), ("2025-03-30", "202503")]


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=MEMORY, total_vcpu=VCPU, app_name="channel_comm_monthly")
    st = main(spark, args)
    print_status(st)
    print("status file", write_status_file(st, args.period))
    spark.stop()
    sys.exit(0 if all(st.values()) else 1)
