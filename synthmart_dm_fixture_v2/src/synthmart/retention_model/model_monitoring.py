#!/usr/bin/env python
# coding: utf-8

# Retention model monitoring
#
# Monthly check of the retention scores: prediction / risk mix of the last 6 runs, drift of the
# 30 model inputs between the training reference (synth_mart.cust_retention_traindata) and the latest
# scoring partition (synth_mart.cust_retention_scoring), emailed as an HTML report.
#
# Run from the workbench: python model_monitoring.py   (top level script, no main())

import os
import sys
import time
import io
import datetime
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication

import numpy as np
import pandas as pd

import pyspark.sql.functions as F

try:
    from scipy.stats import ks_2samp
except ImportError:  # scipy is not on every image
    ks_2samp = None

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.config import get_config
from lakeio.IO import set_data_config
from synthmart.retention_model.Utils.maximum_date import grab_max_partition

schema_pkg = "synthmart.retention_model"
DRY_RUN = os.getenv("DRY_RUN", "1") != "0"
home_path = "/home/workbench"


# ---------------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------------

class ResultCollector:
    """Keeps the per-feature drift rows in plain python lists until the report is built."""

    def __init__(self):
        self.rows = []
        self.failed = []

    def collect(self, row):
        self.rows.append(row)
        if row.get("Status") == "Fail":
            self.failed.append(row.get("Feature"))
        return len(self.rows)

    def persist(self, path):
        # local copy of the drift table for the monitoring share
        frame = pd.DataFrame(self.rows)
        if DRY_RUN:
            print("DRY_RUN: would write drift table to", path)
            return path
        frame.to_csv(path, index=False)
        return path

    def to_frame(self):
        return pd.DataFrame(self.rows)


def detect_drift(train, prod, feature, threshold=0.05):
    """Two sample KS test; drift when the p-value is below the threshold."""
    a = train[feature].dropna()
    b = prod[feature].dropna()
    if ks_2samp is None:
        return {"Feature": feature, "Test": "KS", "Statistic": np.nan, "P-Value": np.nan, "Drift": "n/a"}
    stat, p_value = ks_2samp(a, b)
    drift = "Yes" if p_value < threshold else "No"
    return {"Feature": feature, "Test": "KS", "Statistic": round(stat, 4), "P-Value": round(p_value, 4),
            "Drift": drift}


def calculate_psi(train, prod, feature, bins=10):
    """Population stability index with breakpoints from the training percentiles."""
    expected = train[feature].dropna().values
    actual = prod[feature].dropna().values
    breakpoints = np.percentile(expected, np.linspace(0, 100, bins + 1))
    breakpoints = np.unique(breakpoints)
    if len(breakpoints) < 3:
        breakpoints = np.array([expected.min() - 1, np.median(expected), expected.max() + 1])
    breakpoints[0] = -np.inf
    breakpoints[-1] = np.inf
    expected_perc = np.histogram(expected, breakpoints)[0] / float(len(expected))
    actual_perc = np.histogram(actual, breakpoints)[0] / float(len(actual))
    expected_perc = expected_perc + 0.0001
    actual_perc = actual_perc + 0.0001
    psi_value = np.sum((actual_perc - expected_perc) * np.log(actual_perc / expected_perc))
    status = "Pass" if psi_value < 0.25 else "Fail"
    return {"Feature": feature, "Test": "PSI", "Value": round(psi_value, 4), "Status": status}


def calculate_csi(train, prod, feature):
    """Characteristic stability index for a categorical feature (same formula, categories as bins)."""
    exp = train[feature].astype(str).value_counts(normalize=True)
    act = prod[feature].astype(str).value_counts(normalize=True)
    cats = sorted(set(exp.index) | set(act.index))
    exp = exp.reindex(cats).fillna(0) + 0.0001
    act = act.reindex(cats).fillna(0) + 0.0001
    csi_value = float(np.sum((act - exp) * np.log(act / exp)))
    status = "Pass" if csi_value < 0.25 else "Fail"
    return {"Feature": feature, "Test": "CSI", "Value": round(csi_value, 4), "Status": status}


def color_status(val):
    color = "red" if val == "Fail" else ("green" if val == "Pass" else "black")
    return "color: %s" % color


def styler_html(styler):
    # pandas >= 1.3 has to_html, the workbench image still has render
    if hasattr(styler, "to_html"):
        return styler.to_html()
    return styler.render()


# ---------------------------------------------------------------------------------------------
# config and session
# ---------------------------------------------------------------------------------------------

t0 = time.time()
config = get_config(schema_pkg, "monitorschema.yml")
spark = generate_spark_instance(100, 5)
load_data_from, get_table_partitions, get_table_name, get_table_type = set_data_config(spark, config)

email_cfg = config.get("email", {})
primary_recipient = email_cfg.get("primary_recipient")
bcc_recipients = email_cfg.get("bcc_recipients", [])
run_date = datetime.date.today().strftime("%Y-%m-%d")

print("new_data table:", get_table_name("new_data"), get_table_type("new_data"))
print("ref_data table:", config["sources"]["ref_data"]["table"])


# ---------------------------------------------------------------------------------------------
# prediction mix of the last 6 runs
# ---------------------------------------------------------------------------------------------

pred = spark.sql(f"""select prediction, risk_flag, business_date from synth_mart.cust_retention_scoring
where business_date in (select business_date from synth_mart.cust_retention_scoring group by business_date
order by business_date desc limit 6)""").toPandas()

print(pred.shape)
pred["prediction"] = pred["prediction"].astype(int).astype(str)

melted = pred.melt(id_vars=["business_date"], value_vars=["prediction", "risk_flag"])
counts = melted.groupby(["business_date", "variable", "value"]).size().unstack(["variable", "value"]).fillna(0)
counts.columns = [str(a) + "_" + str(b) for a, b in counts.columns]
counts = counts.rename(columns={"prediction_0": "prediction_0",
                                "prediction_1": "prediction_1",
                                "risk_flag_High": "risk_flag_high",
                                "risk_flag_Low": "risk_flag_low",
                                "risk_flag_Moderate": "risk_flag_moderate"})

for c in ["prediction_0", "prediction_1", "risk_flag_high", "risk_flag_low", "risk_flag_moderate"]:
    if c not in counts.columns:
        counts[c] = 0

counts["all_predictions"] = counts["prediction_0"] + counts["prediction_1"]
counts["perc_high_risk"] = counts["risk_flag_high"] / counts["all_predictions"]
counts["perc_mod_risk"] = counts["risk_flag_moderate"] / counts["all_predictions"]

summary = counts[["all_predictions", "prediction_1", "prediction_0", "risk_flag_high", "risk_flag_moderate",
                  "risk_flag_low", "perc_high_risk", "perc_mod_risk"]].T
summary = summary[sorted(summary.columns, reverse=True)]
summary.index = ["Total # of Predicted Relationships",
                 "# Predicted to Attrite",
                 "# Predicted to Stay",
                 "# High Risk",
                 "# Moderate Risk",
                 "# Low Risk",
                 "% High Risk",
                 "% Moderate Risk"]
print(summary)

pct_rows = ["% High Risk", "% Moderate Risk"]
cnt_rows = [r for r in summary.index if r not in pct_rows]
summary_style = (summary.style
                 .format("{:.2%}", subset=pd.IndexSlice[pct_rows, :])
                 .format("{:,.0f}", subset=pd.IndexSlice[cnt_rows, :])
                 .set_caption("Retention model - last 6 scoring runs"))
summary_html = styler_html(summary_style)


# ---------------------------------------------------------------------------------------------
# drift: latest scoring partition vs training reference
# ---------------------------------------------------------------------------------------------

max_partition = grab_max_partition(spark, get_table_name("new_data"), "business_date")
print("latest partition:", max_partition)

model_cols = ["single_svc_ind", "mob_active_ind", "olb_active_ind", "bill_pay_active_ind",
              "priority_banking_bus_ind", "dd_dpm_balcur", "rev_1", "rev_2", "rev_3", "rev_4", "rev_5", "rev_6",
              "ods_tramt0", "ods_tramt1", "ods_tramt2", "ods_tramt3", "ods_tramt4", "ods_tramt5",
              "dd_ls_dpm_balavg_q3_avg", "dd_ls_dpm_balavg_q2_avg", "dd_ls_dpm_balavg_q1_avg",
              "dd_ls_dpm_balavg_q0_avg", "ods_trcntc0_avg", "ods_trcntc1_avg", "ods_trcntc0_c1_perc",
              "no_of_products_c0_avg", "no_of_products_c1_avg", "rev_c0_avg", "rev_c1_avg", "rev_c0_c1_diff"]

new_data = load_data_from("new_data").select(model_cols).filter(F.col("business_date") == max_partition).toPandas()
ref_data = load_data_from("ref_data").toPandas()
print("new_data:", new_data.shape, "ref_data:", ref_data.shape)

# the training table keeps decimals -> object in pandas
obj_cols = ["rev_1", "rev_2", "rev_3", "rev_4", "rev_5", "rev_6",
            "ods_tramt0", "ods_tramt1", "ods_tramt2", "ods_tramt3", "ods_tramt4", "ods_tramt5",
            "rev_c0_avg", "rev_c1_avg", "rev_c0_c1_diff"]
for c in obj_cols:
    ref_data[c] = ref_data[c].astype(float)
    new_data[c] = new_data[c].astype(float)

cat_features = ["single_svc_ind", "mob_active_ind", "olb_active_ind", "bill_pay_active_ind",
                "priority_banking_bus_ind"]
num_features = [c for c in model_cols if c not in cat_features]

ks_results = ResultCollector()
psi_results = ResultCollector()

for feature in num_features:
    ks_results.collect(detect_drift(ref_data, new_data, feature, threshold=0.05))
    psi_results.collect(calculate_psi(ref_data, new_data, feature, bins=10))

for feature in cat_features:
    psi_results.collect(calculate_csi(ref_data, new_data, feature))

ks_df = ks_results.to_frame()
psi_df = psi_results.to_frame()
print(ks_df)
print(psi_df)

n_drift = int((ks_df["Drift"] == "Yes").sum()) if len(ks_df) else 0
n_fail = len(psi_results.failed)
print("features drifting (KS):", n_drift, "PSI/CSI failures:", n_fail)

ks_html = styler_html(ks_df.style.format({"Statistic": "{:.4f}", "P-Value": "{:.4f}"}))
psi_html = styler_html(psi_df.style.format({"Value": "{:.4f}"}).applymap(color_status, subset=["Status"])
                       if hasattr(psi_df.style, "applymap") else psi_df.style.format({"Value": "{:.4f}"}))

psi_results.persist(os.path.join(home_path, "retention_monitoring", "psi_" + str(max_partition) + ".csv"))


# ---------------------------------------------------------------------------------------------
# summary statistics side by side (mean / median / null rate)
# ---------------------------------------------------------------------------------------------

stats_rows = []
for feature in num_features:
    stats_rows.append({
        "Feature": feature,
        "Train mean": ref_data[feature].mean(),
        "Prod mean": new_data[feature].mean(),
        "Train median": ref_data[feature].median(),
        "Prod median": new_data[feature].median(),
        "Train null %": ref_data[feature].isnull().mean(),
        "Prod null %": new_data[feature].isnull().mean(),
    })
stats_df = pd.DataFrame(stats_rows)
stats_df["Mean change %"] = (stats_df["Prod mean"] - stats_df["Train mean"]) / stats_df["Train mean"].abs()
stats_df = stats_df.replace([np.inf, -np.inf], np.nan)
print(stats_df)

stats_html = styler_html(stats_df.style.format({
    "Train mean": "{:,.2f}", "Prod mean": "{:,.2f}", "Train median": "{:,.2f}", "Prod median": "{:,.2f}",
    "Train null %": "{:.2%}", "Prod null %": "{:.2%}", "Mean change %": "{:.2%}"}))

# older version of the report attached png histograms per feature, dropped when the
# workbench image lost matplotlib
# import matplotlib.pyplot as plt
# for feature in num_features:
#     fig, ax = plt.subplots(figsize=(6, 4))
#     ax.hist(ref_data[feature].dropna(), bins=50, alpha=0.5, density=True, label="train")
#     ax.hist(new_data[feature].dropna(), bins=50, alpha=0.5, density=True, label="prod")
#     ax.legend()
#     fig.savefig(os.path.join(home_path, "retention_monitoring", feature + ".png"))
#     plt.close(fig)


# ---------------------------------------------------------------------------------------------
# score distribution (quick look, deciles of prob1 for the latest run)
# ---------------------------------------------------------------------------------------------

prob = spark.sql(f"""select prob1 from synth_mart.cust_retention_scoring
where business_date = '{max_partition}'""")
quantiles = prob.approxQuantile("prob1", [0.1 * i for i in range(1, 10)], 0.001)
quant_df = pd.DataFrame({"decile": list(range(1, 10)), "prob1": quantiles})
quant_html = quant_df.to_html(index=False, float_format=lambda x: "%.4f" % x)


# ---------------------------------------------------------------------------------------------
# email
# ---------------------------------------------------------------------------------------------

status_line = "No drift detected." if (n_drift == 0 and n_fail == 0) else (
    "<b>%s</b> features drifting (KS) and <b>%s</b> PSI/CSI failures." % (n_drift, n_fail))

html = f"""
<html>
<head>
<style>
  body {{font-family: Arial, sans-serif; font-size: 12px;}}
  table {{border-collapse: collapse;}}
  th, td {{border: 1px solid #999999; padding: 4px 8px; text-align: right;}}
  th {{background-color: #dde4ee;}}
</style>
</head>
<body>
<p>Hello,</p>
<p>Retention model monitoring for the scoring run of <b>{max_partition}</b> (report date {run_date}).</p>
<p>{status_line}</p>
<h3>Predictions - last 6 runs</h3>
{summary_html}
<h3>Kolmogorov-Smirnov test (p-value &lt; 0.05 = drift)</h3>
{ks_html}
<h3>Population / characteristic stability index (Fail when &gt;= 0.25)</h3>
{psi_html}
<h3>Summary statistics - training reference vs latest run</h3>
{stats_html}
<h3>prob1 deciles</h3>
{quant_html}
<p>Reference data: {config["sources"]["ref_data"]["table"]}<br>
Scoring data: {config["sources"]["new_data"]["table"]}</p>
<p>This is an automated message from the retention model monitoring job.</p>
</body>
</html>
"""

msg = MIMEMultipart()
msg["Subject"] = "Retention model monitoring - " + str(max_partition)
msg["From"] = email_cfg.get("sender", "retention-model-monitor@synthcorp.invalid")
msg["To"] = primary_recipient
msg.attach(MIMEText(html, "html"))

csv_buffer = io.StringIO()
pd.concat([ks_df, psi_df], axis=0, sort=False).to_csv(csv_buffer, index=False)
attachment = MIMEApplication(csv_buffer.getvalue().encode("utf-8"), Name="drift_" + str(max_partition) + ".csv")
attachment["Content-Disposition"] = 'attachment; filename="drift_%s.csv"' % max_partition
msg.attach(attachment)

recipients = [primary_recipient] + list(bcc_recipients)

if DRY_RUN:
    print("DRY_RUN: would send monitoring email to", recipients)
    print(html[:2000])
else:
    server = smtplib.SMTP(email_cfg.get("smtp_host", "smtp-relay.synthcorp.invalid"), email_cfg.get("smtp_port", 25))
    server.sendmail(msg["From"], recipients, msg.as_string())
    server.quit()
    print("email sent to", recipients)

print("monitoring done in %.1f min" % ((time.time() - t0) / 60))
