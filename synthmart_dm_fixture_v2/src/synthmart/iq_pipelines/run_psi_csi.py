import os, sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import AUD_PSI_CSI, IQ_PSI_CSI_COLS, IQ_TABLE_MAP, DEFAULT_PERIOD

# PSI/CSI stability -> IQ_PsiCsi
# usual rule of thumb: < 0.10 stable, 0.10-0.25 watch, > 0.25 shifted
PSI_WATCH = 0.10
PSI_SHIFT = 0.25


def bin_count_check(df: DF, min_bins: int = 5) -> int:
    # PSI over fewer than 5 bins is not meaningful, the monitoring job should not write those
    few = df.where(F.col("bin_cnt") < min_bins).count()
    if few:
        print("WARNING: %d features with fewer than %d bins" % (few, min_bins))
    return few


def worst_features(df: DF, n: int = 10) -> None:
    # top CSI movers regardless of flag, model owners like to see the trend early
    (df.select("model_nm", "feature_nm", "psi_val", "csi_val", "stability_flag")
     .orderBy(F.col("csi_val").desc_nulls_last())
     .show(n, False))


def missing_psi(df: DF) -> int:
    n = df.where(F.col("psi_val").isNull() & F.col("csi_val").isNull()).count()
    if n:
        print("features with neither psi nor csi:", n)
    return n


def flag_summary(df: DF) -> None:
    df.groupBy("model_nm", "stability_flag").count().orderBy("model_nm", "stability_flag").show(30, False)


# def psi(expected, actual):
#     import numpy as np
#     e = np.clip(expected, 1e-6, None)
#     a = np.clip(actual, 1e-6, None)
#     return float(np.sum((a - e) * np.log(a / e)))
# (moved to ml_model.monitoring.stability, this job only loads the results now)


def main(spark: SparkSession, period: str = DEFAULT_PERIOD):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[AUD_PSI_CSI]

    df = spark.sql("""
        SELECT model_nm, feature_nm, psi_val, csi_val, bin_cnt,
               CASE WHEN greatest(coalesce(psi_val, 0), coalesce(csi_val, 0)) > {shift} THEN 'SHIFTED'
                    WHEN greatest(coalesce(psi_val, 0), coalesce(csi_val, 0)) > {watch} THEN 'WATCH'
                    ELSE 'STABLE' END AS stability_flag,
               period
        FROM SYNTH_AUDIT.aud_psi_csi
        WHERE period = '{period}'
    """.format(shift=PSI_SHIFT, watch=PSI_WATCH, period=period))

    # print the shifted features so the model owner sees them in the job log
    shifted = df.where(F.col("stability_flag") == "SHIFTED").orderBy(F.col("csi_val").desc()).collect()
    for r in shifted:
        print("SHIFTED", r["model_nm"], r["feature_nm"], r["psi_val"], r["csi_val"])

    bin_count_check(df)
    flag_summary(df)
    worst_features(df)
    missing_psi(df)

    write_data_to_db_env(df.select(*IQ_PSI_CSI_COLS), iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[period])


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=20, total_vcpu=1)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PERIOD)
    spark.stop()
