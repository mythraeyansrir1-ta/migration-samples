import os, sys, time
import argparse
import importlib

from pyspark.ml import PipelineModel

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config


# Entry point for the scoring step of the Livy DAG.
# old cron line, before Livy:
#   spark-submit --py-files dist/synthmart.zip src/synthmart/scoring.py --submodule score_attrition
SCORING_MODULES = {
    "score_attrition": "synthmart.ml_model.scoring.score_attrition",
    "score_shap": "synthmart.ml_model.scoring.score_shap",
    "score_sklearn": "synthmart.ml_model.scoring.score_sklearn",
}


def pipeline_ok(path):
    # fail fast if the fitted pipeline is missing, score_attrition would only fail after reading the input
    try:
        pm = PipelineModel.load(path)
        print("pipeline stages:", len(pm.stages))
        return True
    except Exception as e:
        print("cannot load pipeline", path, str(e)[:200])
        return False


def describe(args):
    # one line for the Livy log so the YARN app can be matched to the DAG run
    return "model=%s submodule=%s run_date=%s mem=%s vcpu=%s" % (
        args.model_name, args.submodule, args.run_date, args.total_memory, args.total_vcpu)


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--model_name", default="attrition")
    p.add_argument("--submodule", default="score_attrition", choices=sorted(SCORING_MODULES))
    p.add_argument("--run_date", default=config.run_date)
    p.add_argument("--total_memory", type=int, default=config.memory)
    p.add_argument("--total_vcpu", type=int, default=config.vcpu)
    args = p.parse_args(argv)

    print(describe(args))
    spark = generate_spark_instance(total_memory=args.total_memory, total_vcpu=args.total_vcpu,
                                    app_name="synthmart-score-" + args.submodule)
    if args.submodule == "score_attrition" and not pipeline_ok(spark_model_config.pipeline_path):
        spark.stop()
        sys.exit(2)

    mod = importlib.import_module(SCORING_MODULES[args.submodule])
    print("scoring", args.model_name, mod.__name__, args.run_date)
    try:
        mod.main(spark, run_date=args.run_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
