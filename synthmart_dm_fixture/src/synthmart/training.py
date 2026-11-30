"""Entry point used by the Livy DAG to run one ml_model training submodule.

Example:
    python -m synthmart.training --model_name attrition --submodule train_attrition_model
"""
import os, sys, time
import argparse
import importlib

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.ml_model import config


# submodule name -> dotted module (each exposes main(spark, run_date=...))
TRAINING_MODULES = {
    "train_attrition_model": "synthmart.ml_model.training.train_attrition_model",
    "train_ovr": "synthmart.ml_model.training.train_ovr",
    "train_sklearn_rf": "synthmart.ml_model.training.train_sklearn_rf",
}
MODEL_DEFAULTS = {
    # model_name -> default submodule
    "attrition": "train_attrition_model",
    "attrition_ovr": "train_ovr",
    "attrition_sklearn": "train_sklearn_rf",
}


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="synthmart model training dispatcher")
    p.add_argument("--model_name", default="attrition")
    p.add_argument("--submodule", default=None, help="one of %s" % ", ".join(sorted(TRAINING_MODULES)))
    p.add_argument("--run_date", default=config.run_date)
    p.add_argument("--total_memory", type=int, default=config.memory,
                   help="executor memory budget in GB (Livy passes this; spark-submit users set it too)")
    p.add_argument("--total_vcpu", type=int, default=config.vcpu)
    return p.parse_args(argv)


def resolve(model_name, submodule):
    sub = submodule or MODEL_DEFAULTS.get(model_name)
    if sub not in TRAINING_MODULES:
        raise SystemExit("unknown training submodule %r for model %r" % (sub, model_name))
    return importlib.import_module(TRAINING_MODULES[sub])


def check_run_date(run_date):
    # month-end training dates only, mid-month runs mix two label windows
    if run_date not in config.spark_model_config.dates:
        print("WARNING: run_date %s not in spark_model_config.dates" % run_date)
        return False
    return True


def main(argv=None):
    args = parse_args(argv)
    mod = resolve(args.model_name, args.submodule)
    print("training", args.model_name, "->", mod.__name__, "run_date", args.run_date)
    check_run_date(args.run_date)
    t0 = time.time()
    spark = generate_spark_instance(total_memory=args.total_memory, total_vcpu=args.total_vcpu,
                                    app_name="synthmart-train-" + args.model_name)
    try:
        mod.main(spark, run_date=args.run_date)
    finally:
        print("training took %.0fs" % (time.time() - t0))
        spark.stop()


if __name__ == "__main__":
    main()
