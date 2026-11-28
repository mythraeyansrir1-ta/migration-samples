"""
Weekly SKU x store demand forecast (``score_demand_forecast``).

Since demand_gbt 3.0 (2022-11) the forecast runs inside a ``PandasUDFType.GROUPED_MAP``
pandas UDF, one ``store_id x category_cd`` group at a time.  The UDF wraps the pure-pandas
:func:`forecast_group`, which the backtest notebooks call directly
(Jupyter_Notebooks/modeling/demand_forecast_gbt_experiment).

Model (``coefficients.json`` of demand_gbt 3.1.0)
-------------------------------------------------
Direct multi-horizon ridge regression per category on ``log1p(units)``.  For horizon h the
inputs are the features known at the origin week (units, moving averages, std, last-year
units, 13-week trend), the target week's seasonality index, planned promo days, holiday
flag, price ratio vs the origin, ``h`` and three Fourier harmonics of the target week of
year.  ``resid_q10`` / ``resid_q90`` of the training residuals give the 80% interval.

Fallbacks, decided per series
-----------------------------
* fewer than ``min_history_weeks`` weeks of history: mean of what exists (``naive``)
* intermittent demand (half or more of the last 13 weeks without sales): Croston's method
* no coefficient file / no coefficients for the category: damped Holt with the seasonal
  ratio (``holt``) - also what the backtests call "production without coefficients"

``price_adjustment_factor`` corrects for an origin week sold at a temporary price: with the
SKU's log-log elasticity e, ``(p_ref / p_origin) ** e`` (p_ref = 13-week mean price),
clipped to ``price_adjustment_clip`` and only applied when the elasticity estimate is
usable (band not INVALID, r^2 above ``min_elasticity_r_squared``).
"""
import collections
import datetime
import logging
import math

from store_analytics.common.date_utils import add_days, format_date, is_week_end, parse_date
from store_analytics.common.exceptions import DataQualityError, ModelLoadError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

MODEL_NAME = "demand_gbt"
DEFAULT_HORIZON = 8
DEFAULT_MIN_HISTORY = 6
DEFAULT_HISTORY_WEEKS = 60
INTERMITTENT_ZERO_SHARE = 0.5
Z_80 = 1.2816
HOLT_ALPHA, HOLT_BETA, HOLT_PHI = 0.3, 0.1, 0.9
CROSTON_ALPHA = 0.1

OUTPUT_COLUMNS = ("product_sk", "sku_id", "store_sk", "store_id", "forecast_week_start_dt", "horizon_week",
                  "forecast_units", "forecast_lower", "forecast_upper", "price_adjustment_factor", "model_name",
                  "model_version", "forecast_method")
OUTPUT_SCHEMA_DDL = ("product_sk BIGINT, sku_id STRING, store_sk BIGINT, store_id STRING, "
                     "forecast_week_start_dt STRING, horizon_week INT, forecast_units DOUBLE, "
                     "forecast_lower DOUBLE, forecast_upper DOUBLE, price_adjustment_factor DOUBLE, "
                     "model_name STRING, model_version STRING, forecast_method STRING")
HISTORY_COLUMNS = ("product_sk", "sku_id", "store_sk", "store_id", "category_cd", "week_start_dt",
                   "units_sold_wk", "units_lag_52w", "units_ma_4w", "units_ma_13w", "units_std_13w",
                   "avg_effective_price", "promo_days_in_week", "seasonality_index", "trend_slope_13w")


# ---------------------------------------------------------------------------------------
# small numeric helpers (executor side, no Spark)
# ---------------------------------------------------------------------------------------
def _num(value, default=None):
    if value is None:
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(number) or math.isinf(number):
        return default
    return number


def _as_date(value):
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    return parse_date(str(value)[:10])


def fourier_features(week_of_year, k=3):
    """Fourier terms of the target week; same definition as features.seasonality.fourier_terms."""
    try:
        from store_analytics.features.seasonality import fourier_terms
        return list(fourier_terms(week_of_year, k=k))
    except ImportError:
        terms = []
        for harmonic in range(1, int(k) + 1):
            angle = 2.0 * math.pi * harmonic * float(week_of_year) / 52.0
            terms.extend([math.sin(angle), math.cos(angle)])
        return terms


def week_of_year(week_start):
    """ISO week number of the (Sunday) week start - what pandas ``.dt.week`` gave in training."""
    return _as_date(week_start).isocalendar()[1]


def category_coefficients(payload, category_cd):
    """``(coefficient block, category used)`` with the payload's fallback category."""
    if not payload:
        return None, None
    categories = payload.get("categories") or {}
    if category_cd in categories:
        return categories[category_cd], category_cd
    fallback = payload.get("fallback_category")
    if fallback in categories:
        return categories[fallback], fallback
    return None, None


# ---------------------------------------------------------------------------------------
# statistical methods
# ---------------------------------------------------------------------------------------
def damped_holt(values, horizon, alpha=HOLT_ALPHA, beta=HOLT_BETA, phi=HOLT_PHI):
    """Damped-trend exponential smoothing; returns (forecasts, residual std)."""
    clean = [_num(v, 0.0) for v in values]
    if not clean:
        return [0.0] * horizon, 0.0
    level, trend = clean[0], (clean[1] - clean[0]) if len(clean) > 1 else 0.0
    residuals = []
    for value in clean[1:]:
        predicted = level + phi * trend
        residuals.append(value - predicted)
        new_level = alpha * value + (1 - alpha) * predicted
        trend = beta * (new_level - level) + (1 - beta) * phi * trend
        level = new_level
    forecasts, damp = [], 0.0
    for h in range(1, horizon + 1):
        damp += phi ** h
        forecasts.append(max(0.0, level + damp * trend))
    sigma = math.sqrt(sum(r * r for r in residuals) / len(residuals)) if residuals else 0.0
    return forecasts, sigma


def croston(values, horizon, alpha=CROSTON_ALPHA):
    """Croston's method for intermittent demand (flat forecast of size / interval)."""
    demand, interval, periods = None, None, 1
    for value in (_num(v, 0.0) for v in values):
        if value > 0:
            if demand is None:
                demand, interval = value, float(periods)
            else:
                demand = alpha * value + (1 - alpha) * demand
                interval = alpha * periods + (1 - alpha) * interval
            periods = 1
        else:
            periods += 1
    if demand is None:
        return [0.0] * horizon
    return [demand / max(interval, 1.0)] * horizon


def price_adjustment(origin_price, reference_price, elasticity, r_squared=None, band=None, clip=(0.5, 2.0),
                     min_r_squared=0.2):
    """``(p_ref / p_origin) ** elasticity`` when the estimate is usable, else 1.0."""
    origin_price, reference_price, elasticity = _num(origin_price), _num(reference_price), _num(elasticity)
    if not origin_price or not reference_price or elasticity is None:
        return 1.0
    if band is not None and str(band).upper() == "INVALID":
        return 1.0
    if r_squared is not None and _num(r_squared, 0.0) < min_r_squared:
        return 1.0
    if origin_price <= 0 or reference_price <= 0:
        return 1.0
    factor = (reference_price / origin_price) ** elasticity
    return max(float(clip[0]), min(float(clip[1]), factor))


# ---------------------------------------------------------------------------------------
# one series
# ---------------------------------------------------------------------------------------
def _target_seasonality(history_by_week, origin_row, target_week):
    last_year = history_by_week.get(format_date(add_days(target_week, -364)))
    if last_year is not None and _num(last_year.get("seasonality_index")) is not None:
        return _num(last_year.get("seasonality_index"))
    return _num(origin_row.get("seasonality_index"), 1.0)


def _linear_forecast(block, feature_names, origin_row, history_by_week, target_week, h, holiday_weeks,
                     fourier_k, ratio_clip):
    ma_13 = _num(origin_row.get("units_ma_13w"), 0.0)
    woy = week_of_year(target_week)
    values = {
        "units_sold_wk": _num(origin_row.get("units_sold_wk"), 0.0),
        "units_ma_4w": _num(origin_row.get("units_ma_4w"), ma_13),
        "units_ma_13w": ma_13,
        "units_std_13w": _num(origin_row.get("units_std_13w"), 0.0),
        "units_lag_52w": _num(origin_row.get("units_lag_52w"), ma_13),
        "trend_slope_13w": _num(origin_row.get("trend_slope_13w"), 0.0),
        "seasonality_index": _target_seasonality(history_by_week, origin_row, target_week),
        "promo_days_in_week": 0.0,
        "holiday_flag": 1.0 if format_date(target_week) in holiday_weeks else 0.0,
        "price_ratio": max(float(ratio_clip[0]), min(float(ratio_clip[1]), 1.0)),
        "h": float(h),
    }
    for i, term in enumerate(fourier_features(woy, k=fourier_k)):
        values["f%d" % i] = term
    weights = block["coef"]
    if len(weights) != len(feature_names):
        raise ModelLoadError("category block has %d coefficients for %d features" % (len(weights), len(feature_names)))
    log_pred = float(block["intercept"]) + sum(float(w) * values.get(name, 0.0) for w, name in zip(weights, feature_names))
    q10, q90 = _num(block.get("resid_q10"), -0.5), _num(block.get("resid_q90"), 0.5)
    widen = 1.0 + 0.05 * (h - 1)
    point = max(0.0, math.expm1(log_pred))
    lower = max(0.0, math.expm1(log_pred + q10 * widen))
    upper = max(point, math.expm1(log_pred + q90 * widen))
    return point, min(lower, point), upper


def forecast_series(series, horizon_weeks=DEFAULT_HORIZON, coefficients=None, holiday_weeks=None,
                    min_history_weeks=DEFAULT_MIN_HISTORY, price_clip=(0.5, 2.0), min_r_squared=0.2):
    """Forecast one SKU x store series (list of dict rows, any order) -> list of dict rows."""
    rows = sorted(series, key=lambda r: str(r["week_start_dt"])[:10])
    if not rows:
        return []
    holiday_weeks = set(holiday_weeks or ())
    origin_row = rows[-1]
    origin_week = _as_date(origin_row["week_start_dt"])
    units = [_num(r.get("units_sold_wk"), 0.0) for r in rows]
    history_by_week = dict((str(r["week_start_dt"])[:10], r) for r in rows)
    recent = units[-13:]
    zero_share = sum(1 for u in recent if u <= 0) / float(len(recent))

    payload = coefficients or {}
    block, _ = category_coefficients(payload, origin_row.get("category_cd"))
    feature_names = list(payload.get("features") or [])
    fourier_k = int(payload.get("fourier_k", 3))
    ratio_clip = payload.get("price_ratio_clip") or (0.3, 2.0)

    prices = [_num(r.get("avg_effective_price")) for r in rows[-13:]]
    prices = [p for p in prices if p]
    reference_price = sum(prices) / len(prices) if prices else None
    factor = price_adjustment(origin_row.get("avg_effective_price"), reference_price,
                              origin_row.get("elasticity_coef"), origin_row.get("elasticity_r_squared"),
                              origin_row.get("elasticity_band"), clip=price_clip, min_r_squared=min_r_squared)

    if len(rows) < min_history_weeks:
        method = "naive"
        mean = sum(units) / len(units)
        points = [(mean, mean * 0.5, mean * 1.5)] * horizon_weeks
    elif zero_share >= INTERMITTENT_ZERO_SHARE:
        method = "croston"
        flat = croston(units, horizon_weeks)
        points = [(f, 0.0, f + Z_80 * math.sqrt(max(f, 0.0)) * math.sqrt(h + 1.0))
                  for h, f in enumerate(flat)]
    elif block is not None and feature_names:
        method = "linear"
        points = []
        for h in range(1, horizon_weeks + 1):
            target_week = add_days(origin_week, 7 * h)
            points.append(_linear_forecast(block, feature_names, origin_row, history_by_week, target_week, h,
                                           holiday_weeks, fourier_k, ratio_clip))
    else:
        method = "holt"
        forecasts, sigma = damped_holt(units, horizon_weeks)
        origin_index = _num(origin_row.get("seasonality_index"), 1.0) or 1.0
        points = []
        for h, value in enumerate(forecasts, start=1):
            target_week = add_days(origin_week, 7 * h)
            ratio = _target_seasonality(history_by_week, origin_row, target_week) / origin_index
            ratio = max(0.5, min(2.0, ratio))
            point = value * ratio
            spread = Z_80 * sigma * math.sqrt(h)
            points.append((point, max(0.0, point - spread), point + spread))

    output = []
    for h, (point, lower, upper) in enumerate(points, start=1):
        target_week = add_days(origin_week, 7 * h)
        output.append(collections.OrderedDict([
            ("product_sk", origin_row.get("product_sk")),
            ("sku_id", origin_row.get("sku_id")),
            ("store_sk", origin_row.get("store_sk")),
            ("store_id", origin_row.get("store_id")),
            ("forecast_week_start_dt", format_date(target_week)),
            ("horizon_week", h),
            ("forecast_units", round(point * factor, 4)),
            ("forecast_lower", round(lower * factor, 4)),
            ("forecast_upper", round(upper * factor, 4)),
            ("price_adjustment_factor", round(factor, 6)),
            ("forecast_method", method),
        ]))
    return output


def forecast_group(pdf, horizon_weeks=DEFAULT_HORIZON, coefficients=None, holiday_weeks=None,
                   model_name=MODEL_NAME, model_version=None, min_history_weeks=DEFAULT_MIN_HISTORY,
                   price_clip=(0.5, 2.0), min_r_squared=0.2):
    """Forecast every SKU x store series in ``pdf`` (pandas) -> pandas frame of OUTPUT_COLUMNS.

    ``pdf`` holds weekly rows of ``product_demand_features`` (optionally with the SKU's
    ``elasticity_coef`` / ``elasticity_r_squared`` / ``elasticity_band``).  It can be a single
    series (backtests) or a whole store x category group (the GROUPED_MAP UDF).
    """
    import pandas as pd
    if pdf is None or len(pdf) == 0:
        return pd.DataFrame(columns=list(OUTPUT_COLUMNS))
    version = model_version or (coefficients or {}).get("version") or "statistical"
    records = pdf.to_dict("records")
    by_series = collections.OrderedDict()
    for record in records:
        by_series.setdefault((record.get("sku_id"), record.get("store_id")), []).append(record)
    rows = []
    for _, series in by_series.items():
        for row in forecast_series(series, horizon_weeks=horizon_weeks, coefficients=coefficients,
                                   holiday_weeks=holiday_weeks, min_history_weeks=min_history_weeks,
                                   price_clip=price_clip, min_r_squared=min_r_squared):
            row["model_name"] = model_name
            row["model_version"] = version
            rows.append(row)
    result = pd.DataFrame(rows, columns=list(OUTPUT_COLUMNS))
    for column in ("product_sk", "store_sk"):
        result[column] = pd.to_numeric(result[column], errors="coerce").astype("float64").fillna(-1).astype("int64")
    result["horizon_week"] = result["horizon_week"].astype("int32")
    for column in ("forecast_units", "forecast_lower", "forecast_upper", "price_adjustment_factor"):
        result[column] = result[column].astype("float64")
    return result


def build_forecast_udf(horizon_weeks, coefficients, holiday_weeks, model_version, min_history_weeks,
                       price_clip, min_r_squared):
    """GROUPED_MAP pandas UDF around :func:`forecast_group` (Spark 2.4 ``groupby().apply``)."""
    from pyspark.sql.functions import pandas_udf, PandasUDFType
    holidays = sorted(holiday_weeks or ())

    def forecast(pdf):
        numeric = [c for c in HISTORY_COLUMNS if c not in ("sku_id", "store_id", "category_cd", "week_start_dt")]
        for column in numeric + ["elasticity_coef", "elasticity_r_squared"]:
            if column in pdf.columns:
                pdf[column] = pdf[column].astype("float64")
        return forecast_group(pdf, horizon_weeks=horizon_weeks, coefficients=coefficients, holiday_weeks=holidays,
                              model_version=model_version, min_history_weeks=min_history_weeks,
                              price_clip=price_clip, min_r_squared=min_r_squared)

    return pandas_udf(forecast, OUTPUT_SCHEMA_DDL, PandasUDFType.GROUPED_MAP)


# ---------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------
class DemandForecastScoringJob(SparkJob):
    """Forecast weekly units per SKU x store for the next ``horizon_weeks`` weeks."""

    job_name = "score_demand_forecast"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.FEAT_PRODUCT_DEMAND, Tables.FEAT_PRICE_ELASTICITY, Tables.DIM_DATE)
    output_tables = (Tables.MART_DEMAND_FORECAST,)
    input_sources = ("hdfs:/data/synthmart/models/demand_gbt",)
    spark_profile = "large"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(DemandForecastScoringJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.registry = None
        self.loader = None

    def _model_setting(self, key, default=None):
        value = self.config.get("models.%s.%s" % (MODEL_NAME, key))
        return default if value is None else value

    def _load_coefficients(self):
        from store_analytics.scoring.model_loader import ModelLoader
        from store_analytics.scoring.model_registry import ModelRegistry
        if self.registry is None:
            self.registry = ModelRegistry(self.config)
        if self.loader is None:
            self.loader = ModelLoader(self.config, registry=self.registry)
        version = self.param("model_version") or self.registry.get_model(MODEL_NAME).champion_version
        try:
            bundle = self.loader.load(MODEL_NAME, version)
        except ModelLoadError as exc:
            if self.param("allow_statistical_fallback", False, cast=bool):
                self.logger.warning("Coefficients unavailable (%s); forecasting with damped Holt only", exc)
                return None, version
            raise
        payload = bundle.model
        if not isinstance(payload, dict) or "categories" not in payload:
            raise ModelLoadError("demand coefficients payload without categories", model_name=MODEL_NAME,
                                 version=version)
        expected = list(self._model_setting("features", []))
        if expected and list(payload.get("features") or []) != expected:
            self.logger.warning("Coefficient file features differ from models.yaml; the file wins")
        return payload, version

    def origin_week(self):
        """Latest complete week (Sunday start) on or before the run date."""
        latest_start = add_days(self.run_date, -6)
        days_back = (latest_start.weekday() + 1) % 7
        return add_days(latest_start, -days_back)

    def read_history(self, origin_week, history_weeks):
        from pyspark.sql import functions as F
        start = add_days(origin_week, -7 * (history_weeks - 1))
        history = self.read_table(Tables.FEAT_PRODUCT_DEMAND,
                                  self.partition_range_filter("week_start_dt", start, origin_week),
                                  columns=list(HISTORY_COLUMNS))
        active = (history.where(F.col("week_start_dt") == format_date(origin_week))
                  .where(F.coalesce(F.col("units_ma_13w"), F.lit(0)) > float(self.param("min_units_ma_13w", 0.0,
                                                                                        cast=float)))
                  .select("sku_id", "store_id").distinct())
        return history.join(active, ["sku_id", "store_id"], "inner")

    def elasticity_frame(self, origin_week):
        """Chain-level elasticity per SKU from the latest as_of_week, weighted by weeks observed."""
        from pyspark.sql import functions as F
        frame = self.read_table(Tables.FEAT_PRICE_ELASTICITY,
                                self.partition_range_filter("as_of_week", add_days(origin_week, -91), origin_week))
        latest = frame.agg(F.max("as_of_week").alias("w")).collect()[0]["w"]
        if latest is None:
            return None
        weights = F.coalesce(F.col("weeks_observed"), F.lit(1)).cast("double")
        return (frame.where(F.col("as_of_week") == latest)
                .where(F.col("elasticity_band") != "INVALID")
                .groupBy("sku_id")
                .agg((F.sum(F.col("elasticity_coef") * weights) / F.sum(weights)).alias("elasticity_coef"),
                     (F.sum(F.col("r_squared") * weights) / F.sum(weights)).alias("elasticity_r_squared"),
                     F.first("elasticity_band").alias("elasticity_band")))

    def holiday_weeks(self, origin_week, horizon):
        from pyspark.sql import functions as F
        start, end = add_days(origin_week, 7), add_days(origin_week, 7 * (horizon + 1) - 1)
        rows = (self.read_table(Tables.DIM_DATE, columns=["calendar_date", "week_start_date", "is_holiday"])
                .where(F.col("calendar_date").between(F.lit(format_date(start)).cast("date"),
                                                      F.lit(format_date(end)).cast("date")))
                .where(F.col("is_holiday"))
                .select("week_start_date").distinct().collect())
        return sorted(format_date(_as_date(r["week_start_date"])) for r in rows)

    def execute(self):
        from pyspark.sql import functions as F
        force = self.param("force", False, cast=bool)
        if not force and not is_week_end(self.run_date):
            return self.skip("demand forecast runs on the fiscal week end (Saturday); pass --param force=true")
        horizon = int(self.param("horizon_weeks", self._model_setting("horizon_weeks", DEFAULT_HORIZON), cast=int))
        history_weeks = int(self._model_setting("history_weeks", DEFAULT_HISTORY_WEEKS))
        min_history = int(self._model_setting("min_history_weeks", DEFAULT_MIN_HISTORY))
        price_clip = tuple(self._model_setting("price_adjustment_clip", [0.5, 2.0]))
        min_r2 = float(self._model_setting("min_elasticity_r_squared", 0.2))
        group_cols = list(self._model_setting("group_by", ["store_id", "category_cd"]))

        coefficients, version = self._load_coefficients()
        origin = self.origin_week()
        history = self.read_history(origin, history_weeks)
        if not history.take(1):
            raise PartitionNotFoundError("no product_demand_features for origin week %s" % format_date(origin),
                                         table=Tables.FEAT_PRODUCT_DEMAND, partition=format_date(origin))
        elasticity = self.elasticity_frame(origin)
        if elasticity is not None:
            history = history.join(F.broadcast(elasticity), "sku_id", "left")
        else:
            history = (history.withColumn("elasticity_coef", F.lit(None).cast("double"))
                       .withColumn("elasticity_r_squared", F.lit(None).cast("double"))
                       .withColumn("elasticity_band", F.lit(None).cast("string")))
        holidays = self.holiday_weeks(origin, horizon)
        udf = build_forecast_udf(horizon, coefficients, holidays, version, min_history, price_clip, min_r2)
        forecasts = self.persist(history.groupby(*group_cols).apply(udf))

        summary = forecasts.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("sku_id", "store_id").alias("series"),
            F.sum(F.when(F.col("forecast_units").isNull(), 1).otherwise(0)).alias("null_units"),
            F.sum(F.when(F.col("forecast_units") < 0, 1).otherwise(0)).alias("negative_units"),
            F.sum("forecast_units").alias("total_units"),
            F.avg("price_adjustment_factor").alias("avg_price_factor"),
        ).collect()[0]
        if not summary["rows"]:
            raise DataQualityError("demand forecast produced no rows for origin %s" % format_date(origin),
                                   rule_id="FORECAST_EMPTY")
        if summary["null_units"] or summary["negative_units"]:
            raise DataQualityError("demand forecast has %d NULL and %d negative unit forecasts"
                                   % (summary["null_units"], summary["negative_units"]), rule_id="FORECAST_INVALID")
        methods = dict((r["forecast_method"], int(r["count"]) // horizon)
                       for r in forecasts.groupBy("forecast_method").count().collect())

        output = (forecasts.drop("forecast_method")
                  .withColumn("load_ts", F.current_timestamp())
                  .withColumn("forecast_run_dt", F.lit(self.run_date_str)))
        self.write_table(output, Tables.MART_DEMAND_FORECAST)

        metrics = collections.OrderedDict()
        metrics["origin_week"] = format_date(origin)
        metrics["horizon_weeks"] = horizon
        metrics["model_version"] = version
        metrics["series"] = int(summary["series"])
        metrics["forecast_rows"] = int(summary["rows"])
        metrics["total_forecast_units"] = round(float(summary["total_units"] or 0.0), 2)
        metrics["avg_price_adjustment_factor"] = round(float(summary["avg_price_factor"] or 1.0), 6)
        metrics["holiday_weeks"] = ",".join(holidays) or "-"
        metrics.update(("series_by_method.%s" % k, v) for k, v in sorted(methods.items()))
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(DemandForecastScoringJob.main())
