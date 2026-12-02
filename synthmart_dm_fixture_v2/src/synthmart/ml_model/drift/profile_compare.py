import json
import sys

import pandas as pd
import pyspark.sql.functions as F

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.drift import drift_constants as dc


def load_profiles(spark, run_date):
    rows = spark.sql(f"""
        SELECT feature_nm, profile_json
        FROM {dc.DRIFT_TABLE}
        WHERE model_nm = '{dc.MODEL_NM}' AND run_date = '{run_date}'
    """).collect()
    return {r["feature_nm"]: json.loads(r["profile_json"]) for r in rows}


def rel_change(a, b):
    if a is None or b is None:
        return None
    if a == 0:
        return None if b == 0 else float("inf")
    return (b - a) / abs(a)


def compare(base, curr):
    out = []
    for f in sorted(set(base) | set(curr)):
        b = base.get(f, {})
        c = curr.get(f, {})
        mean_chg = rel_change(b.get("mean"), c.get("mean"))
        std_ratio = (c.get("std") / b.get("std")) if b.get("std") and c.get("std") is not None else None
        null_chg = None
        if b.get("null_rate") is not None and c.get("null_rate") is not None:
            null_chg = c["null_rate"] - b["null_rate"]
        status = "OK"
        if mean_chg is not None and abs(mean_chg) >= dc.MEAN_SHIFT_ALERT:
            status = "ALERT"
        elif mean_chg is not None and abs(mean_chg) >= dc.MEAN_SHIFT_WARN:
            status = "WARN"
        if std_ratio is not None and (std_ratio > dc.STD_RATIO_WARN or std_ratio < 1 / dc.STD_RATIO_WARN):
            status = "WARN" if status == "OK" else status
        if null_chg is not None and null_chg > dc.NULL_RATE_ALERT:
            status = "ALERT"
        out.append({"feature_nm": f, "mean_chg": mean_chg, "std_ratio": std_ratio, "null_chg": null_chg,
                    "status": status, "missing": "base" if not b else ("curr" if not c else "")})
    return pd.DataFrame(out)


def quantile_shift(base, curr, key="p50"):
    # change of a profile quantile (v2 profiles have "q")
    out = {}
    for f in set(base) & set(curr):
        bq = (base[f].get("q") or {}).get(key)
        cq = (curr[f].get("q") or {}).get(key)
        out[f] = rel_change(bq, cq)
    return out


def plot_mean_changes(res, out_path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    sub = res.dropna(subset=["mean_chg"])
    if not len(sub):
        return None
    colors = {"OK": "#55a868", "WARN": "#ccb974", "ALERT": "#c44e52"}
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(sub["feature_nm"], sub["mean_chg"] * 100, color=[colors.get(s, "grey") for s in sub["status"]])
    ax.axhline(100 * dc.MEAN_SHIFT_WARN, linestyle=":", color="grey")
    ax.axhline(-100 * dc.MEAN_SHIFT_WARN, linestyle=":", color="grey")
    ax.set_ylabel("mean change %")
    plt.xticks(rotation=45, ha="right", fontsize=8)
    fig.tight_layout()
    fig.savefig(out_path, dpi=110)
    plt.close(fig)
    return out_path


def history(spark, feature_nm, n=6):
    # mean of one feature over the last n profile runs
    rows = (spark.table(dc.DRIFT_TABLE)
                 .where((F.col("model_nm") == dc.MODEL_NM) & (F.col("feature_nm") == feature_nm))
                 .orderBy(F.col("run_date").desc())
                 .limit(n)
                 .toLocalIterator())
    out = [(r["run_date"], json.loads(r["profile_json"]).get("mean")) for r in rows]
    return sorted(out)


def main(spark, run_date=None, base_run_date=None):
    run_date = run_date or config.run_date
    base_run_date = base_run_date or spark_model_config.training_dates[-1]
    base = load_profiles(spark, base_run_date)
    curr = load_profiles(spark, run_date)
    if not base or not curr:
        print("eeeee missing profiles: base=%d curr=%d" % (len(base), len(curr)))
        return None
    res = compare(base, curr)
    res["p50_chg"] = res["feature_nm"].map(quantile_shift(base, curr))
    plot_mean_changes(res, "%s/compare_%s.png" % (dc.LOCAL_PROFILE_DIR, run_date))
    pd.set_option("display.width", 160)
    print(res)
    alerts = res[res["status"] == "ALERT"]
    if len(alerts):
        print("drift alerts on:", list(alerts["feature_nm"]))
    res.to_csv("%s/compare_%s_vs_%s.csv" % (dc.LOCAL_PROFILE_DIR, run_date, base_run_date), index=False)
    return res


if __name__ == "__main__":
    spark = session_init()
    main(spark, *(sys.argv[1:3]))
    spark.stop()
