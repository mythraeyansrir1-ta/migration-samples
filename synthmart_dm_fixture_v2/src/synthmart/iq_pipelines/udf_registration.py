# Hive UDFs used by the IQ extracts.
#
# synth_mask_acct : masks customer / account ids for the dev SQL Server copy
#                   ('C00012345' -> 'C*****345'); prod loads keep the real ids.
# synth_bal_band  : buckets a balance into the IQ display bands (A..F).
#
# Both live in the platform team's jar (synth-hive-udfs). The jar path is fixed
# per cluster; bump the version here when the platform team publishes a new one.
import os

from pyspark.sql import SparkSession


UDF_JAR_VERSION = "1.4"
_REGISTERED = set()


def register_mask_udf(spark: SparkSession) -> str:
    if "synth_mask_acct" in _REGISTERED:
        return "synth_mask_acct"
    spark.sql("create temporary function synth_mask_acct as 'com.synthcorp.hive.udf.MaskAcct' "
              "using jar 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.4.jar'")
    _REGISTERED.add("synth_mask_acct")
    return "synth_mask_acct"


def register_band_udf(spark: SparkSession) -> str:
    if "synth_bal_band" in _REGISTERED:
        return "synth_bal_band"
    spark.sql("create temporary function synth_bal_band as 'com.synthcorp.hive.udf.BalanceBand' "
              "using jar 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.4.jar'")
    _REGISTERED.add("synth_bal_band")
    return "synth_bal_band"


def register_udfs(spark: SparkSession, names=None) -> list:
    """Registers the IQ Hive UDFs on the session.

    Args:
        spark (SparkSession): Hive-enabled session.
        names (list): Subset of UDF names; all when None.

    Returns:
        list: Names that were registered.
    """
    funcs = {
        "synth_mask_acct": register_mask_udf,
        "synth_bal_band": register_band_udf,
    }
    names = names or list(funcs)
    done = []
    for n in names:
        if n not in funcs:
            print("unknown udf", n)
            continue
        try:
            done.append(funcs[n](spark))
        except Exception as e:
            # the jar is missing on the local docker image; extracts fall back to the python versions
            print("could not register", n, ":", str(e)[:300])
    print("registered udfs:", done)
    return done


def should_mask(environment: str) -> bool:
    # mask everywhere except prod, unless explicitly turned off for a data fix
    if os.getenv("IQ_DISABLE_MASK", "0") == "1":
        return False
    return environment != "prod"


def mask_expr(col_name: str, environment: str) -> str:
    # SQL expression for a masked (or unmasked) id column
    if should_mask(environment):
        return "synth_mask_acct(%s) AS %s" % (col_name, col_name)
    return col_name


def py_mask(value):
    # python fallback with the same output as the Hive UDF
    if value is None:
        return None
    s = str(value)
    if len(s) <= 4:
        return "*" * len(s)
    return s[0] + "*" * (len(s) - 4) + s[-3:]


def py_bal_band(bal):
    if bal is None:
        return None
    b = float(bal)
    if b < 1000:
        return "A"
    if b < 10000:
        return "B"
    if b < 50000:
        return "C"
    if b < 250000:
        return "D"
    if b < 1000000:
        return "E"
    return "F"
