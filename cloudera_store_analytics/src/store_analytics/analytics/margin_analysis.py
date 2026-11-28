"""
Margin bridge -- period-close analysis export for Finance.

Explains the change of the net margin rate of a closed fiscal period against the same period
last year, from synth_mart.margin_summary (written at period end by
sql/marts/mart_margin_summary.hql):

    net margin rate change (bps) = category mix + category margin rates
                                   + supplier promo funding - shrink proxy

with, per category c (shares and rates on net sales, LY = last year):

    mix_c  = (TY share_c - LY share_c) x (LY rate_c - LY total rate)
    rate_c =  TY share_c x (TY rate_c - LY rate_c)

The same decomposition is produced in money (volume / mix / rate effect on gross margin
dollars).  The rate effect is further split with SKU-level sales from v_sales_enriched into a
selling price effect and a unit cost effect for SKUs sold in both periods; the remainder
(new / discontinued SKUs, returns, rounding) is reported as ``other_rate``.

Exports (``/data/synthmart/exports/margin_bridge/<yyyymmdd>/``): ``bridge/`` (bridge lines,
CSV), ``categories/`` (category detail, CSV), ``regions/`` (summary bridge per region) and
``summary.json``; picked up by
reporting/finance_margin_report.py.  The notebook Jupyter_Notebooks/analytics/
margin_bridge_walkthrough walks through the same bridge at department level.

History:
    2021-11  NS   first version for the FY2021 P10 close (RDE-1410)
    2023-03  NS   bps bridge aligned with the finance walkthrough format (RDE-2061)
    2023-08  KM   price / cost split of the rate effect from v_sales_enriched (RDE-2160)
"""
import collections
import json
import logging

from pyspark.sql import functions as F
from pyspark.sql import types as T

from store_analytics.common.date_utils import (
    fiscal_period_bounds,
    fiscal_period_id,
    format_fiscal_period_id,
    is_fiscal_period_end,
    parse_fiscal_period_id,
)
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOGGER = logging.getLogger(__name__)

EXPORT_NAME = "margin_bridge"
BPS = 10000.0

CategoryTotals = collections.namedtuple(
    "CategoryTotals", "dept_cd category_cd net_sales gross_margin promo_funding shrink")

BRIDGE_SCHEMA = T.StructType([
    T.StructField("sort_order", T.IntegerType(), False),
    T.StructField("component", T.StringType(), False),
    T.StructField("bps", T.DoubleType(), True),
    T.StructField("amount", T.DoubleType(), True),
    T.StructField("description", T.StringType(), True),
])
REGION_SCHEMA = T.StructType([
    T.StructField("region_cd", T.StringType(), False),
    T.StructField("ty_net_sales", T.DoubleType(), True),
    T.StructField("ly_net_sales", T.DoubleType(), True),
    T.StructField("ty_net_margin_pct", T.DoubleType(), True),
    T.StructField("ly_net_margin_pct", T.DoubleType(), True),
    T.StructField("net_margin_change_bps", T.DoubleType(), True),
    T.StructField("mix_bps", T.DoubleType(), True),
    T.StructField("rate_bps", T.DoubleType(), True),
    T.StructField("funding_bps", T.DoubleType(), True),
    T.StructField("shrink_bps", T.DoubleType(), True),
])
CATEGORY_SCHEMA = T.StructType([
    T.StructField("dept_cd", T.StringType(), True),
    T.StructField("category_cd", T.StringType(), True),
    T.StructField("ty_net_sales", T.DoubleType(), True),
    T.StructField("ly_net_sales", T.DoubleType(), True),
    T.StructField("ty_share_pct", T.DoubleType(), True),
    T.StructField("ly_share_pct", T.DoubleType(), True),
    T.StructField("ty_margin_rate_pct", T.DoubleType(), True),
    T.StructField("ly_margin_rate_pct", T.DoubleType(), True),
    T.StructField("mix_bps", T.DoubleType(), True),
    T.StructField("rate_bps", T.DoubleType(), True),
    T.StructField("mix_amt", T.DoubleType(), True),
    T.StructField("rate_amt", T.DoubleType(), True),
    T.StructField("price_effect_amt", T.DoubleType(), True),
    T.StructField("cost_effect_amt", T.DoubleType(), True),
])


def ly_period_id(period_id):
    """Same fiscal period one year earlier: FY2023P11 -> FY2022P11."""
    year, period = parse_fiscal_period_id(period_id)
    return format_fiscal_period_id(year - 1, period)


def _ratio(numerator, denominator):
    return float(numerator) / float(denominator) if denominator else None


def totals_by_category(rows):
    """``{(dept_cd, category_cd): CategoryTotals}`` from aggregated margin_summary rows."""
    totals = collections.OrderedDict()
    for row in rows:
        data = row.asDict() if hasattr(row, "asDict") else dict(row)
        key = (data["dept_cd"], data["category_cd"])
        totals[key] = CategoryTotals(data["dept_cd"], data["category_cd"], float(data["net_sales"] or 0.0),
                                     float(data["gross_margin"] or 0.0), float(data["promo_funding"] or 0.0),
                                     float(data["shrink"] or 0.0))
    return totals


def totals_by_region(rows):
    """``({region_cd: {(dept, category): CategoryTotals}}, chain totals)`` from region x category rows."""
    by_region = collections.OrderedDict()
    chain = collections.OrderedDict()
    for row in rows:
        data = row.asDict() if hasattr(row, "asDict") else dict(row)
        by_region.setdefault(data["region_cd"], []).append(data)
        key = (data["dept_cd"], data["category_cd"])
        current = chain.get(key, (0.0, 0.0, 0.0, 0.0))
        chain[key] = tuple(a + float(data[f] or 0.0) for a, f in
                           zip(current, ("net_sales", "gross_margin", "promo_funding", "shrink")))
    chain_totals = collections.OrderedDict(
        (key, CategoryTotals(key[0], key[1], *values)) for key, values in chain.items())
    return collections.OrderedDict((region, totals_by_category(items)) for region, items in by_region.items()), \
        chain_totals


def region_bridges(ty_by_region, ly_by_region):
    """Summary bridge per region; regions without sales in one of the periods are skipped."""
    rows = []
    for region in sorted(set(ty_by_region) | set(ly_by_region)):
        ty, ly = ty_by_region.get(region), ly_by_region.get(region)
        if not ty or not ly or _sum(ty, "net_sales") <= 0 or _sum(ly, "net_sales") <= 0:
            LOGGER.info("Region %s has no sales in one of the periods; no regional bridge", region)
            continue
        summary, _, _ = compute_margin_bridge(ty, ly)
        rows.append((region, summary["ty_net_sales"], summary["ly_net_sales"], summary["ty_net_margin_pct"],
                     summary["ly_net_margin_pct"], summary["net_margin_change_bps"], summary["mix_bps"],
                     summary["rate_bps"], summary["funding_bps"], summary["shrink_bps"]))
    return rows


def _sum(totals, field):
    return sum(getattr(item, field) for item in totals.values())


def compute_margin_bridge(ty_totals, ly_totals, price_cost=None):
    """Bridge of the net margin rate and gross margin dollars, TY vs LY.

    ``ty_totals`` / ``ly_totals``: output of :func:`totals_by_category`.  ``price_cost``:
    optional ``{(dept_cd, category_cd): (price_effect_amt, cost_effect_amt)}``.

    Returns ``(summary dict, bridge lines, category rows)``; the mix and rate components add
    up exactly to the gross margin rate change (and volume + mix + rate to the dollar change).
    """
    s1, s0 = _sum(ty_totals, "net_sales"), _sum(ly_totals, "net_sales")
    if s1 <= 0 or s0 <= 0:
        raise DataQualityError("margin bridge needs positive net sales in both periods (TY %.2f, LY %.2f)"
                               % (s1, s0), rule_id="MARGIN_BRIDGE_SALES")
    gm1, gm0 = _sum(ty_totals, "gross_margin"), _sum(ly_totals, "gross_margin")
    r1, r0 = gm1 / s1, gm0 / s0
    f1, f0 = _sum(ty_totals, "promo_funding") / s1, _sum(ly_totals, "promo_funding") / s0
    k1, k0 = _sum(ty_totals, "shrink") / s1, _sum(ly_totals, "shrink") / s0
    n1, n0 = r1 + f1 - k1, r0 + f0 - k0

    categories = []
    mix_total = rate_total = mix_amt_total = rate_amt_total = 0.0
    price_total = cost_total = 0.0
    keys = list(ty_totals.keys()) + [key for key in ly_totals.keys() if key not in ty_totals]
    for key in keys:
        ty = ty_totals.get(key)
        ly = ly_totals.get(key)
        w1 = ty.net_sales / s1 if ty else 0.0
        w0 = ly.net_sales / s0 if ly else 0.0
        rc1 = _ratio(ty.gross_margin, ty.net_sales) if ty else None
        rc0 = _ratio(ly.gross_margin, ly.net_sales) if ly else None
        # a category new this year has no LY rate: it enters at the LY average (pure mix)
        base_rate = rc0 if rc0 is not None else r0
        mix = (w1 - w0) * (base_rate - r0)
        rate = w1 * ((rc1 if rc1 is not None else base_rate) - base_rate)
        mix_total += mix
        rate_total += rate
        mix_amt_total += s1 * mix
        rate_amt_total += s1 * rate
        price_effect, cost_effect = (price_cost or {}).get(key, (None, None))
        price_total += price_effect or 0.0
        cost_total += cost_effect or 0.0
        categories.append((key[0], key[1], ty.net_sales if ty else 0.0, ly.net_sales if ly else 0.0,
                           round(w1 * 100, 4), round(w0 * 100, 4),
                           round(rc1 * 100, 4) if rc1 is not None else None,
                           round(rc0 * 100, 4) if rc0 is not None else None,
                           round(mix * BPS, 4), round(rate * BPS, 4), round(s1 * mix, 2), round(s1 * rate, 2),
                           round(price_effect, 2) if price_effect is not None else None,
                           round(cost_effect, 2) if cost_effect is not None else None))

    volume_amt = (s1 - s0) * r0
    funding_bps, shrink_bps = (f1 - f0) * BPS, -(k1 - k0) * BPS
    lines = [
        (1, "ly_net_margin_rate", round(n0 * BPS, 4), round(n0 * s0, 2), "LY net margin rate / dollars"),
        (2, "category_mix", round(mix_total * BPS, 4), round(mix_amt_total, 2), "shift of sales between categories"),
        (3, "category_rates", round(rate_total * BPS, 4), round(rate_amt_total, 2), "margin rate change within categories"),
        (4, "volume", 0.0, round(volume_amt, 2), "net sales change at LY margin rate (dollars only)"),
        (5, "promo_funding", round(funding_bps, 4), round(f1 * s1 - f0 * s0, 2), "supplier promo funding"),
        (6, "shrink_proxy", round(shrink_bps, 4), round(-(k1 * s1 - k0 * s0), 2), "shrink proxy (negative = more shrink)"),
        (7, "ty_net_margin_rate", round(n1 * BPS, 4), round(n1 * s1, 2), "TY net margin rate / dollars"),
    ]
    if price_cost:
        other = rate_amt_total - price_total - cost_total
        lines.extend([
            (8, "rate_price_effect", None, round(price_total, 2), "selling price change of SKUs sold in both periods"),
            (9, "rate_cost_effect", None, round(cost_total, 2), "unit cost change of SKUs sold in both periods"),
            (10, "rate_other", None, round(other, 2), "new / discontinued SKUs, returns, discount mix"),
        ])
    summary = collections.OrderedDict([
        ("ty_net_sales", round(s1, 2)), ("ly_net_sales", round(s0, 2)),
        ("ty_gross_margin_pct", round(r1 * 100, 4)), ("ly_gross_margin_pct", round(r0 * 100, 4)),
        ("ty_net_margin_pct", round(n1 * 100, 4)), ("ly_net_margin_pct", round(n0 * 100, 4)),
        ("net_margin_change_bps", round((n1 - n0) * BPS, 2)),
        ("gross_margin_change_bps", round((r1 - r0) * BPS, 2)),
        ("mix_bps", round(mix_total * BPS, 2)), ("rate_bps", round(rate_total * BPS, 2)),
        ("funding_bps", round(funding_bps, 2)), ("shrink_bps", round(shrink_bps, 2)),
        ("bridge_residual_bps", round(((n1 - n0) - (mix_total + rate_total) - (f1 - f0) + (k1 - k0)) * BPS, 6)),
    ])
    return summary, lines, categories


def sku_price_cost_effects(ty_lines, ly_lines):
    """Price and cost effect per category for SKUs sold (net of returns) in both periods.

    price effect = TY units x (TY avg net price - LY avg net price)
    cost effect  = -TY units x (TY avg unit cost - LY avg unit cost)
    """
    def per_sku(lines):
        return (lines.where(~F.coalesce(F.col("is_return"), F.lit(False)))
                .groupBy("dept_cd", "category_cd", "sku_id")
                .agg(F.sum("qty").alias("units"), F.sum(F.col("net_amt").cast("double")).alias("net"),
                     F.sum(F.col("cost_amt").cast("double")).alias("cost"))
                .where(F.col("units") > 0))

    ty = per_sku(ty_lines).alias("ty")
    ly = per_sku(ly_lines).alias("ly")
    both = ty.join(ly, ["dept_cd", "category_cd", "sku_id"])
    price = F.col("ty.units") * (F.col("ty.net") / F.col("ty.units") - F.col("ly.net") / F.col("ly.units"))
    cost = -F.col("ty.units") * (F.col("ty.cost") / F.col("ty.units") - F.col("ly.cost") / F.col("ly.units"))
    rows = (both.groupBy("dept_cd", "category_cd")
            .agg(F.sum(price).alias("price_effect"), F.sum(cost).alias("cost_effect"))
            .collect())
    return dict(((row["dept_cd"], row["category_cd"]), (float(row["price_effect"] or 0.0),
                                                        float(row["cost_effect"] or 0.0))) for row in rows)


class MarginAnalysisJob(SparkJob):
    """Export the period-close margin bridge (TY vs LY) for Finance."""

    job_name = "analysis_margin_analysis"
    pipeline = "finance_margin"
    input_tables = (Tables.MART_MARGIN_SUMMARY, Tables.V_SALES_ENRICHED)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/margin_bridge",)
    spark_profile = "medium"

    def target_period(self):
        explicit = self.param("fiscal_period_id")
        if explicit:
            year, period = parse_fiscal_period_id(explicit)
            return format_fiscal_period_id(year, period)
        if is_fiscal_period_end(self.run_date) or self.param("force", False, cast=bool):
            return fiscal_period_id(self.run_date)
        return None

    def category_totals(self, period_id):
        """``(per-region totals, chain totals)`` of one fiscal period of margin_summary."""
        summary = self.read_table(Tables.MART_MARGIN_SUMMARY, {"fiscal_period_id": period_id})
        rows = (summary.groupBy(F.coalesce(F.col("region_cd"), F.lit("UNK")).alias("region_cd"), "dept_cd",
                                "category_cd")
                .agg(F.sum(F.col("net_sales_amt").cast("double")).alias("net_sales"),
                     F.sum(F.col("gross_margin_amt").cast("double")).alias("gross_margin"),
                     F.sum(F.col("promo_funding_amt").cast("double")).alias("promo_funding"),
                     F.sum(F.col("shrink_proxy_amt").cast("double")).alias("shrink"))
                .orderBy("region_cd", "dept_cd", "category_cd")
                .collect())
        if not rows:
            raise PartitionNotFoundError("margin_summary has no rows for %s" % period_id,
                                         table=Tables.MART_MARGIN_SUMMARY, partition="fiscal_period_id=%s" % period_id)
        return totals_by_region(rows)

    def period_lines(self, period_id):
        year, period = parse_fiscal_period_id(period_id)
        start, end = fiscal_period_bounds(year, period)
        return self.read_table(Tables.V_SALES_ENRICHED, self.partition_range_filter("sale_dt", start, end),
                               columns=["dept_cd", "category_cd", "sku_id", "qty", "net_amt", "cost_amt", "is_return"])

    def execute(self):
        period_id = self.target_period()
        if period_id is None:
            return self.skip("%s is not a fiscal period end (pass --param fiscal_period_id=FYyyyyPnn)"
                             % self.run_date_str)
        ly_id = ly_period_id(period_id)
        ty_regions, ty_totals = self.category_totals(period_id)
        ly_regions, ly_totals = self.category_totals(ly_id)

        price_cost = None
        if self.param("sku_level", True, cast=bool):
            price_cost = sku_price_cost_effects(self.period_lines(period_id), self.period_lines(ly_id))
        summary, lines, categories = compute_margin_bridge(ty_totals, ly_totals, price_cost)
        if abs(summary["bridge_residual_bps"]) > 0.01:
            raise DataQualityError("margin bridge does not close: residual %.6f bps" % summary["bridge_residual_bps"],
                                   rule_id="MARGIN_BRIDGE_CLOSE")
        summary["fiscal_period_id"] = period_id
        summary["ly_fiscal_period_id"] = ly_id

        bridge_df = self.spark.createDataFrame(lines, BRIDGE_SCHEMA)
        category_df = self.spark.createDataFrame(categories, CATEGORY_SCHEMA)
        self.write_export(bridge_df, "bridge")
        self.write_export(category_df, "categories")
        regions = region_bridges(ty_regions, ly_regions)
        self.write_export(self.spark.createDataFrame(regions, REGION_SCHEMA), "regions")
        self.write_summary(summary)
        self.logger.info("Net margin %s vs %s: %.2f%% -> %.2f%% (%+.1f bps; mix %+.1f, rates %+.1f, funding %+.1f, "
                         "shrink %+.1f)", period_id, ly_id, summary["ly_net_margin_pct"], summary["ty_net_margin_pct"],
                         summary["net_margin_change_bps"], summary["mix_bps"], summary["rate_bps"],
                         summary["funding_bps"], summary["shrink_bps"])
        metrics = collections.OrderedDict(summary)
        metrics["categories"] = len(categories)
        metrics["regions"] = len(regions)
        if regions:
            worst = min(regions, key=lambda row: row[5])
            metrics["worst_region"] = worst[0]
            metrics["worst_region_change_bps"] = worst[5]
        return metrics

    # ---------------------------------------------------------------------------------- exports
    def export_dir(self):
        return self.paths.export_dir(EXPORT_NAME, self.run_date)

    def write_export(self, df, name):
        path = "%s/%s" % (self.export_dir(), name)
        if self.dry_run:
            self.logger.info("[dry-run] not writing %s", path)
            return path
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(self.paths.qualify(path))
        self.logger.info("Exported %s", path)
        return path

    def write_summary(self, summary):
        from store_analytics.common.hdfs_utils import HdfsClient
        path = "%s/summary.json" % self.export_dir()
        HdfsClient(self.config, dry_run=self.dry_run).write_text(path, json.dumps(summary, indent=2, sort_keys=True))
        return path


if __name__ == "__main__":
    import sys
    sys.exit(MarginAnalysisJob.main())
