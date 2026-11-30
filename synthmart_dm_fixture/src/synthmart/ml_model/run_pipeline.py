# Runs the attrition model stages in order in one Spark session.
# Production runs each stage as its own Oozie action; this is for the monthly rerun / dev.
#   spark-submit --master yarn --deploy-mode client src/synthmart/ml_model/run_pipeline.py --stages all
import os, copy, time
import sys
import argparse
import traceback

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init

from synthmart.ml_model.features import build_model_input
from synthmart.ml_model.delta_features import delta_features
from synthmart.ml_model.training import train_attrition_model
from synthmart.ml_model.training import train_sklearn_rf
from synthmart.ml_model.scoring import score_attrition
from synthmart.ml_model.scoring import score_shap
from synthmart.ml_model.monitoring import monthly_monitoring, stability
from synthmart.ml_model.drift import profile_writer

STAGE_ORDER = ["features", "delta", "training", "sklearn", "scoring", "shap", "monitoring", "stability", "drift"]

# training is only rerun quarterly
DEFAULT_STAGES = ["features", "delta", "scoring", "shap", "monitoring", "stability", "drift"]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="attrition model pipeline")
    p.add_argument("--run-date", default=config.run_date)
    p.add_argument("--stages", default=",".join(DEFAULT_STAGES),
                   help="comma separated list from %s or 'all'" % ",".join(STAGE_ORDER))
    p.add_argument("--continue-on-error", action="store_true")
    return p.parse_args(argv)


def run_stage(spark, name, run_date):
    if name == "features":
        return build_model_input.main(spark, run_date=run_date)
    if name == "delta":
        return delta_features.main(spark, run_date)
    if name == "training":
        return train_attrition_model.main(spark, run_date)
    if name == "sklearn":
        return train_sklearn_rf.main(spark, run_date)
    if name == "scoring":
        return score_attrition.main(spark, run_date)
    if name == "shap":
        return score_shap.main(spark, run_date)
    if name == "monitoring":
        return monthly_monitoring.main(spark, run_date)
    if name == "stability":
        return stability.main(spark, run_date)
    if name == "drift":
        return profile_writer.main(spark, run_date)
    raise ValueError("unknown stage " + name)


def main(spark, run_date=None, stages=None, continue_on_error=False):
    run_date = run_date or config.run_date
    stages = stages or DEFAULT_STAGES
    if stages == ["all"]:
        stages = list(STAGE_ORDER)
    stages = [s for s in STAGE_ORDER if s in stages]
    print("run_date", run_date, "stages", stages, spark_model_config(run_date))
    timings = {}
    for s in stages:
        t0 = time.time()
        print("=" * 20, "stage", s, "=" * 20)
        try:
            run_stage(spark, s, run_date)
        except Exception:
            traceback.print_exc()
            if not continue_on_error:
                raise
            print("eeeee stage failed, continuing:", s)
        timings[s] = round(time.time() - t0, 1)
    for s, t in timings.items():
        print("%-12s %8.1fs" % (s, t))
    return timings


if __name__ == "__main__":
    args = parse_args()
    spark = session_init()
    main(spark, args.run_date, args.stages.split(","), args.continue_on_error)
    spark.stop()
