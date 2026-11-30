import os
import json

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from synthmart.channel_model_commercial.config import cfg, LOCAL_OUT
from synthmart.channel_model_commercial.utils import numeric_columns


class EdaChecks(object):
    """Quick EDA on the commercial feature table before training. Prints, writes one json."""

    def __init__(self, df, name="ftr_channel_commercial"):

        self.df = df.cache()

        self.name = name

        self.n = self.df.count()

        self.results = {"rows": self.n}


    def null_rates(self):

        out = {}

        for c in self.df.columns:
            # one job per column, slow but the table is small
            if c in self.df.columns and dict(self.df.dtypes)[c] != "string":
                nulls = self.df.where(F.col(c).isNull()).count()
                out[c] = round(nulls / float(max(self.n, 1)), 4)

        self.results["null_rates"] = out

        return out


    def zero_rates(self):

        out = {}

        cols = numeric_columns(self.df)

        for c in cols:
            if c not in self.df.columns:
                continue
            zeros = self.df.where(F.col(c) == 0).count()
            out[c] = round(zeros / float(max(self.n, 1)), 4)

        self.results["zero_rates"] = out

        return out


    def label_balance(self, label_col="pref_channel"):

        rows = self.df.groupBy(label_col).count().collect()

        dist = {r[label_col]: r["count"] for r in rows}

        self.results["label_balance"] = dist

        print("label balance", dist)

        return dist


    def correlations(self, cols=None, thresh=0.9):

        cols = cols or [c for c in cfg.feature_cols if c in self.df.columns]

        high = []

        for i, a in enumerate(cols):
            for b in cols[i + 1:]:
                r = self.df.stat.corr(a, b)
                if r is not None and abs(r) >= thresh:
                    high.append((a, b, round(r, 3)))

        self.results["high_corr"] = high

        for a, b, r in high:
            print("highly correlated:", a, b, r)

        return high


    def type_check(self, expected):

        bad = []

        types = dict(self.df.dtypes)

        for c, t in expected.items():
            if c in types and types[c] != t:
                bad.append((c, types[c], t))

        self.results["type_mismatch"] = bad

        return bad


    def save(self, path=None):

        path = path or os.path.join(LOCAL_OUT, "eda_" + self.name + ".json")

        d = os.path.dirname(path)

        if d and not os.path.exists(d):
            os.makedirs(d)

        with open(path, "w") as fh:
            json.dump(self.results, fh, indent=2, default=str)

        self.df.unpersist()

        return path


def run_all(df: DF) -> dict:
    eda = EdaChecks(df)
    eda.null_rates()
    eda.zero_rates()
    eda.label_balance()
    eda.correlations()
    print("eda saved to", eda.save())
    return eda.results
