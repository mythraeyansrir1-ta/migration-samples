# exploring daily balances for the deposit trend thresholds (pyspark shell copy/paste)
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from pyspark import SparkContext
from pyspark.sql import SQLContext

sc = SparkContext.getOrCreate()
sqlContext = SQLContext(sc)

bd = "2025-07-27"
# bd = "2025-06-29"
# bd = "2025-05-25"

bal = sqlContext.table("SYNTH_CORE.core_daily_balances").where("business_date = '%s'" % bd)
bal.registerTempTable("bal")

per_fam = sqlContext.sql("""
    select product_family, count(*) as n, avg(ledger_bal) as avg_bal,
           percentile_approx(ledger_bal, 0.5) as p50,
           percentile_approx(ledger_bal, 0.99) as p99
    from bal
    group by product_family
""")
per_fam.show()

# per customer totals to pandas for the histogram (sampled, the full thing does not fit)
cust = sqlContext.sql("select cust_id, sum(ledger_bal) as tot from bal group by cust_id").sample(False, 0.02, 11)
pdf = cust.toPandas()
pdf["tot"] = pdf["tot"].astype(float)
print(pdf["tot"].describe())
print("eeeee", len(pdf))

if not os.path.exists("output/plots"):
    os.makedirs("output/plots")
fig, ax = plt.subplots(figsize=(8, 4))
ax.hist(pdf["tot"].clip(upper=pdf["tot"].quantile(0.99)), bins=60)
ax.set_title("customer deposit balance " + bd)
fig.savefig("output/plots/explore_balances_hist.png", dpi=100)

# share of customers below 500 -> MIN_BAL in deposit_trends
print((pdf["tot"] < 500).mean())

# product family mix by balance band
pdf["band"] = (pdf["tot"] // 10000).clip(upper=20)
print(pdf.groupby("band").size())
# pdf.to_csv("output/explore_balances_sample.csv", index=False)

# tried the 90 day change here as well, moved to insights/deposit_trends.py
# old = sqlContext.table("SYNTH_CORE.core_daily_balances").where("business_date = '2025-04-27'")
# chg = cust.join(old.groupBy("cust_id").sum("ledger_bal"), "cust_id")
# chg.show()
