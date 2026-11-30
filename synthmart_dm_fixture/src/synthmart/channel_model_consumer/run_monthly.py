import os, sys, time

from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.utils import get_spark
from synthmart.channel_model_consumer import build_features, train, score, plots


# consumer channel model, monthly: build features, retrain every month (it is cheap), score
# usage: python run_monthly.py [run_date] [period] [--no-train]


def run(spark, run_date, period, do_train=True):
    times = {}

    t0 = time.time()
    with_retry(build_features.main, spark, run_date, period)
    times["features"] = time.time() - t0

    if do_train:
        t0 = time.time()
        train.main(spark)
        times["train"] = time.time() - t0

    t0 = time.time()
    with_retry(score.main, spark, period)
    times["score"] = time.time() - t0

    ftr = spark.table(config.ftr_table).where("period = '%s'" % period)
    plots.plot_channel_mix(ftr, period)

    for k, v in times.items():
        print("%-10s %.1fs" % (k, v))
    print("timings ->", write_timings(times, period))
    return times


def with_retry(fn, *args, retries=1, wait=60, **kwargs):
    # one retry for the step, YARN preemption kills the occasional executor at month end
    for attempt in range(retries + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            print("attempt %s of %s failed: %s" % (attempt + 1, fn.__name__, e))
            if attempt == retries:
                raise
            time.sleep(wait)


def write_timings(times, period, out_dir="output"):
    if not os.path.exists(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "cons_run_" + period + ".txt")
    with open(path, "w") as fh:
        for k, v in times.items():
            fh.write("%s %.1f\n" % (k, v))
    return path


def args_from_argv(argv):
    pos = [a for a in argv if not a.startswith("--")]
    run_date = pos[0] if len(pos) > 0 else config.run_date
    period = pos[1] if len(pos) > 1 else run_date[:4] + run_date[5:7]
    return run_date, period, "--no-train" not in argv


# old schedule trained quarterly
# if period[4:] not in ("03", "06", "09", "12"):
#     do_train = False


if __name__ == "__main__":
    run_date, period, do_train = args_from_argv(sys.argv[1:])
    spark = get_spark()
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")   # mapInPandas in score
    run(spark, run_date, period, do_train)
    spark.stop()
