import sys
import numpy as np

import pyspark.sql.functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation

from sparkprofile import generate_spark_instance

# pearson correlation between the customer 360 numeric features
NUMERIC = ["age_yrs", "tenure_months", "product_cnt", "total_bal", "total_rev_12m", "digital_flag"]
HIGH_CORR = 0.80


def plot_matrix(mat, cols, path="output/plots/c360_correlation.png"):
    import os
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    if not os.path.exists(os.path.dirname(path)):
        os.makedirs(os.path.dirname(path))
    fig, ax = plt.subplots(figsize=(6, 5))
    im = ax.imshow(mat, vmin=-1, vmax=1, cmap="RdBu_r")
    ax.set_xticks(range(len(cols)))
    ax.set_xticklabels(cols, rotation=45, ha="right", fontsize=8)
    ax.set_yticks(range(len(cols)))
    ax.set_yticklabels(cols, fontsize=8)
    fig.colorbar(im)
    fig.tight_layout()
    fig.savefig(path, dpi=100)
    return path


def scan(spark, period="202507"):
    df = spark.table("SYNTH_FEATURES.ftr_customer_360").where(F.col("period") == period)
    cols = [c for c in NUMERIC if c in df.columns]
    df = df.select(*[F.col(c).cast("double").alias(c) for c in cols]).na.drop()
    va = VectorAssembler(inputCols=cols, outputCol="features")
    vec = va.transform(df).select("features")
    mat = Correlation.corr(vec, "features").collect()[0][0].toArray()
    pairs = []
    for i in range(len(cols)):
        for j in range(i + 1, len(cols)):
            if abs(mat[i][j]) >= HIGH_CORR:
                pairs.append((cols[i], cols[j], round(float(mat[i][j]), 3)))
    plot_matrix(mat, cols)
    print(np.round(mat, 2))
    print("highly correlated:", pairs)
    return pairs


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=20, total_vcpu=2)
    scan(spark, sys.argv[1] if len(sys.argv) > 1 else "202507")
    spark.stop()
