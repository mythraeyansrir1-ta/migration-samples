"""
Currency conversion to the reporting currency (USD) for the core facts.

Source: ``synth_stage.stg_fx_rates`` (daily close from the finance database, loaded by
``FxRatesJdbcExtractJob``; weekends and finance holidays are carried forward by
``sql/staging/stg_fx_rates_backfill.hql``).  The Canadian stores (region R04) sell in CAD,
everything else is USD, but the code does not assume a currency list.

Rules agreed with Finance (FIN-REQ-2020-07):

* a sale is converted with the rate of its business date (``sale_dt``), never the load date;
* when the rate of a day is missing the last published rate is used for at most
  ``max_carry_days`` days (default 5 - a long weekend plus a finance holiday), after that the
  amount stays NULL and the fact build reports the gap;
* if only the inverse quote exists (USD->CAD) the rate is derived as 1 / rate;
* amounts are converted at full precision and rounded half-up to cents once, at the end.
"""
import datetime
import logging

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, TimestampType

from store_analytics.common.constants import BASE_CURRENCY
from store_analytics.common.dataframe_utils import to_decimal
from store_analytics.common.date_utils import add_days, format_date, parse_date
from store_analytics.common.exceptions import DataQualityError, SchemaMismatchError
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

DEFAULT_RATE_TYPES = ("DAILY_CLOSE",)
DEFAULT_LOOKBACK_DAYS = 7
DEFAULT_MAX_CARRY_DAYS = 5
MISSING_RATE_POLICIES = ("null", "error", "latest")
RATE_TYPE = "decimal(18,8)"

FX_COLUMNS = ("rate_dt", "from_currency_cd", "to_currency_cd", "rate", "is_carried_forward", "carry_days")


def _date_literal_list(start, end):
    return F.expr("sequence(to_date('{}'), to_date('{}'), interval 1 day)".format(format_date(start),
                                                                                 format_date(end)))


def _spark_of(df):
    session = getattr(df, "sparkSession", None)
    return session if session is not None else df.sql_ctx.sparkSession


def with_inverse_rates(rates_df, to_currency=BASE_CURRENCY):
    """Add ``X -> to_currency`` rows derived as ``1 / rate`` from ``to_currency -> X`` quotes.

    Direct quotes always win; derived rows are only added for (date, currency) pairs that
    have no direct quote.  Rows are flagged ``is_derived``.
    """
    direct = (rates_df.where(F.col("to_currency_cd") == to_currency)
              .withColumn("is_derived", F.lit(False)))
    inverse = (rates_df.where((F.col("from_currency_cd") == to_currency) & (F.col("rate") > 0))
               .select(F.col("rate_dt"),
                       F.col("to_currency_cd").alias("from_currency_cd"),
                       F.col("from_currency_cd").alias("to_currency_cd"),
                       (F.lit(1).cast("decimal(38,18)") / F.col("rate").cast("decimal(38,18)"))
                       .cast(RATE_TYPE).alias("rate"),
                       F.col("source_ts"),
                       F.col("is_carried_forward"))
               .withColumn("is_derived", F.lit(True)))
    missing = inverse.join(direct.select("rate_dt", "from_currency_cd"), ["rate_dt", "from_currency_cd"], "left_anti")
    columns = ["rate_dt", "from_currency_cd", "to_currency_cd", "rate", "source_ts", "is_carried_forward", "is_derived"]
    return direct.select(*columns).unionByName(missing.select(*columns))


def load_fx_rates(read_table_fn, start_date, end_date, to_currency=BASE_CURRENCY, lookback_days=DEFAULT_LOOKBACK_DAYS,
                  max_carry_days=DEFAULT_MAX_CARRY_DAYS, rate_types=DEFAULT_RATE_TYPES, currencies=None):
    """Daily rates ``from_currency_cd -> to_currency`` for every day of ``[start_date, end_date]``.

    ``read_table_fn(table_name, partition_filter)`` is normally ``SparkJob.read_table`` so the
    read stays stub-able in tests.  The partitions from ``lookback_days`` before the start are
    read as well, to seed the carry-forward.  Result columns: :data:`FX_COLUMNS`
    (``rate_dt`` as ``YYYY-MM-DD`` string, like the partition values of the facts) plus an
    identity row ``to_currency -> to_currency`` = 1 per day.
    """
    start, end = parse_date(start_date), parse_date(end_date)
    if start > end:
        raise ValueError("load_fx_rates: start %s after end %s" % (start, end))
    seed_start = add_days(start, -int(lookback_days))
    partition_filter = "rate_dt BETWEEN '{}' AND '{}'".format(format_date(seed_start), format_date(end))
    raw = read_table_fn(Tables.STG_FX_RATES, partition_filter)
    missing = [c for c in ("rate_dt", "from_currency_cd", "to_currency_cd", "rate") if c not in raw.columns]
    if missing:
        raise SchemaMismatchError("stg_fx_rates frame lacks %s" % ", ".join(missing), table=Tables.STG_FX_RATES)

    rates = raw
    if rate_types and "rate_type" in raw.columns:
        rates = rates.where(F.col("rate_type").isNull() | F.col("rate_type").isin(*list(rate_types)))
    for optional, default in (("source_ts", F.lit(None).cast("timestamp")),
                              ("is_carried_forward", F.lit(False))):
        if optional not in rates.columns:
            rates = rates.withColumn(optional, default)
    rates = rates.select(F.col("rate_dt").cast("string").alias("rate_dt"),
                         F.upper(F.trim(F.col("from_currency_cd"))).alias("from_currency_cd"),
                         F.upper(F.trim(F.col("to_currency_cd"))).alias("to_currency_cd"),
                         F.col("rate").cast(RATE_TYPE).alias("rate"),
                         F.col("source_ts"),
                         F.coalesce(F.col("is_carried_forward"), F.lit(False)).alias("is_carried_forward"))
    rates = rates.where(F.col("rate").isNotNull() & (F.col("rate") > 0))
    rates = with_inverse_rates(rates, to_currency=to_currency)

    # one quote per day and currency: published beats carried, direct beats derived, newest wins
    best = Window.partitionBy("rate_dt", "from_currency_cd").orderBy(
        F.col("is_carried_forward").asc(), F.col("is_derived").asc(), F.col("source_ts").desc_nulls_last())
    quotes = (rates.withColumn("_rn", F.row_number().over(best)).where(F.col("_rn") == 1)
              .select("rate_dt", "from_currency_cd", "rate", "is_carried_forward"))
    if currencies:
        quotes = quotes.where(F.col("from_currency_cd").isin(*[c.upper() for c in currencies]))

    spark = _spark_of(raw)
    calendar = spark.range(1).select(F.explode(_date_literal_list(seed_start, end)).alias("d")).select(
        F.date_format(F.col("d"), "yyyy-MM-dd").alias("rate_dt"))
    currency_list = quotes.select("from_currency_cd").distinct()
    grid = calendar.crossJoin(F.broadcast(currency_list))
    filled = grid.join(quotes, ["rate_dt", "from_currency_cd"], "left")

    by_currency = Window.partitionBy("from_currency_cd").orderBy("rate_dt").rowsBetween(Window.unboundedPreceding, 0)
    filled = (filled
              .withColumn("_source_dt", F.when(F.col("rate").isNotNull() & ~F.col("is_carried_forward"),
                                               F.col("rate_dt")))
              .withColumn("_last_rate", F.last(F.col("rate"), ignorenulls=True).over(by_currency))
              .withColumn("_last_source_dt", F.last(F.col("_source_dt"), ignorenulls=True).over(by_currency)))
    carry_days = F.datediff(F.to_date(F.col("rate_dt")), F.to_date(F.col("_last_source_dt")))
    filled = filled.withColumn("carry_days", F.coalesce(carry_days, F.lit(None)).cast("int"))
    usable = F.col("_last_rate").isNotNull() & (
        F.col("carry_days").isNull() | (F.col("carry_days") <= F.lit(int(max_carry_days))))
    result = filled.select(
        F.col("rate_dt"),
        F.col("from_currency_cd"),
        F.lit(to_currency).alias("to_currency_cd"),
        F.when(usable, F.col("_last_rate")).cast(RATE_TYPE).alias("rate"),
        (F.coalesce(F.col("carry_days"), F.lit(0)) > 0).alias("is_carried_forward"),
        F.col("carry_days"),
    ).where(F.col("rate_dt") >= format_date(start)).where(F.col("from_currency_cd") != to_currency)

    identity = calendar.where(F.col("rate_dt") >= format_date(start)).select(
        F.col("rate_dt"), F.lit(to_currency).alias("from_currency_cd"), F.lit(to_currency).alias("to_currency_cd"),
        F.lit(1).cast(RATE_TYPE).alias("rate"), F.lit(False).alias("is_carried_forward"),
        F.lit(0).cast("int").alias("carry_days"))
    LOG.info("FX rates %s..%s to %s prepared (lookback %d days, carry limit %d days)", start, end, to_currency,
             int(lookback_days), int(max_carry_days))
    return result.select(*FX_COLUMNS).unionByName(identity.select(*FX_COLUMNS))


def _date_key(df, date_col):
    """``YYYY-MM-DD`` string for the join, whatever the type of ``date_col``."""
    data_type = dict((f.name, f.dataType) for f in df.schema.fields)[date_col]
    if isinstance(data_type, (DateType, TimestampType)):
        return F.date_format(F.col(date_col), "yyyy-MM-dd")
    if isinstance(data_type, StringType):
        return F.substring(F.trim(F.col(date_col)), 1, 10)
    return F.date_format(F.col(date_col).cast("date"), "yyyy-MM-dd")


def _output_names(amount_cols, suffix):
    if isinstance(amount_cols, dict):
        return list(amount_cols.items())
    cols = [amount_cols] if isinstance(amount_cols, str) else list(amount_cols)
    return [(c, c + suffix) for c in cols]


def convert_to_base(df, amount_cols, currency_col, date_col, fx_df, rate_out_col="fx_rate_to_usd", suffix="_usd",
                    base_currency=BASE_CURRENCY, on_missing="null", scale=2):
    """Convert ``amount_cols`` of ``df`` to the base currency.

    Adds ``rate_out_col`` (DECIMAL(18,8)) and one ``<amount><suffix>`` column per amount
    (DECIMAL(18, ``scale``)); ``amount_cols`` may also be a ``{source: target}`` dict.  Rows
    in the base currency get rate 1 without a lookup; a NULL currency is treated as base
    currency (legacy POS files before 2020 had no currency column).

    ``on_missing``: ``"null"`` leaves rate and amounts NULL, ``"error"`` raises
    :class:`DataQualityError` listing the gaps, ``"latest"`` falls back to the most recent
    rate of the currency inside ``fx_df`` (used by the restatement backfills).
    """
    if on_missing not in MISSING_RATE_POLICIES:
        raise ValueError("on_missing must be one of %s" % (MISSING_RATE_POLICIES,))
    outputs = _output_names(amount_cols, suffix)
    missing_cols = [c for c in [currency_col, date_col] + [src for src, _ in outputs] if c not in df.columns]
    if missing_cols:
        raise SchemaMismatchError("convert_to_base: frame lacks %s" % ", ".join(missing_cols))

    lookup = F.broadcast(fx_df.where(F.col("to_currency_cd") == base_currency).select(
        F.col("rate_dt").cast("string").alias("_fx_dt"),
        F.col("from_currency_cd").alias("_fx_ccy"),
        F.col("rate").cast(RATE_TYPE).alias("_fx_rate")))
    currency = F.upper(F.coalesce(F.col(currency_col), F.lit(base_currency)))
    keyed = (df.withColumn("_fx_key_dt", _date_key(df, date_col))
             .withColumn("_fx_key_ccy", currency))
    joined = keyed.join(lookup, (F.col("_fx_key_dt") == F.col("_fx_dt")) & (F.col("_fx_key_ccy") == F.col("_fx_ccy")),
                        "left")
    rate = F.when(F.col("_fx_key_ccy") == base_currency, F.lit(1).cast(RATE_TYPE)).otherwise(F.col("_fx_rate"))
    joined = joined.withColumn("_fx_effective_rate", rate)

    if on_missing == "latest":
        latest = Window.partitionBy("from_currency_cd").orderBy(F.col("rate_dt").desc())
        fallback = F.broadcast(fx_df.where((F.col("to_currency_cd") == base_currency) & F.col("rate").isNotNull())
                               .withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1)
                               .select(F.col("from_currency_cd").alias("_fb_ccy"),
                                       F.col("rate").cast(RATE_TYPE).alias("_fb_rate")))
        joined = (joined.join(fallback, F.col("_fx_key_ccy") == F.col("_fb_ccy"), "left")
                  .withColumn("_fx_effective_rate", F.coalesce(F.col("_fx_effective_rate"), F.col("_fb_rate")))
                  .drop("_fb_ccy", "_fb_rate"))
    elif on_missing == "error":
        gaps = (joined.where(F.col("_fx_effective_rate").isNull())
                .select("_fx_key_dt", "_fx_key_ccy").distinct().limit(50).collect())
        if gaps:
            pairs = sorted("%s/%s" % (row["_fx_key_ccy"], row["_fx_key_dt"]) for row in gaps)
            raise DataQualityError("no FX rate to %s for %d currency/date pair(s): %s"
                                   % (base_currency, len(pairs), ", ".join(pairs[:10])),
                                   rule_id="FX_RATE_MISSING", details={"pairs": pairs})

    result = joined.withColumn(rate_out_col, F.col("_fx_effective_rate").cast(RATE_TYPE))
    for source, target in outputs:
        converted = F.col(source).cast("decimal(38,10)") * F.col(rate_out_col).cast("decimal(38,10)")
        result = result.withColumn(target, to_decimal(converted, 18, scale))
    return result.drop("_fx_key_dt", "_fx_key_ccy", "_fx_dt", "_fx_ccy", "_fx_rate", "_fx_effective_rate")


def missing_rate_summary(converted_df, rate_col="fx_rate_to_usd", currency_col="currency_cd", date_col=None,
                         limit=20):
    """``{"rows_without_rate": n, "pairs": [...]}`` for metrics and the DQ log after a conversion."""
    gaps = converted_df.where(F.col(rate_col).isNull())
    group_cols = [currency_col] + ([date_col] if date_col else [])
    rows = gaps.groupBy(*group_cols).count().orderBy(F.col("count").desc()).limit(int(limit)).collect()
    total = sum(int(row["count"]) for row in rows)
    pairs = ["/".join(str(row[c]) for c in group_cols) for row in rows]
    if total:
        LOG.warning("%d row(s) without an FX rate (top pairs: %s)", total, ", ".join(pairs[:5]))
    return {"rows_without_rate": total, "pairs": pairs}


def rate_lookup(fx_df, base_currency=BASE_CURRENCY):
    """``{(rate_dt, currency): Decimal}`` for driver-side use (a few hundred rows at most).

    The reporting jobs convert their already-aggregated totals with it; never use it on
    row-level data.
    """
    rows = (fx_df.where((F.col("to_currency_cd") == base_currency) & F.col("rate").isNotNull())
            .select("rate_dt", "from_currency_cd", "rate").collect())
    return dict(((str(row["rate_dt"]), row["from_currency_cd"]), row["rate"]) for row in rows)


def default_fx_window(run_date, late_window_days):
    """``(start, end)`` of the rates a daily fact build needs: run date minus the late window."""
    end = parse_date(run_date)
    return end - datetime.timedelta(days=int(late_window_days or 0)), end
