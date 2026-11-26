"""Convert local transaction amounts to the base currency."""

from decimal import ROUND_HALF_UP, Decimal

from pyspark.sql import functions as F

from synthmart.common.constants import BASE_CURRENCY

CENT = Decimal("0.01")


def convert(amount, rate):
    """Decimal conversion with banker-free half-up rounding to cents."""
    if amount is None or rate is None:
        return None
    return (Decimal(str(amount)) * Decimal(str(rate))).quantize(CENT, rounding=ROUND_HALF_UP)


def base_rates(fx_df, rate_date_col="rate_date"):
    """Keep only <ccy> -> BASE_CURRENCY rows, one per currency and date."""
    return (fx_df.filter(F.col("to_currency") == BASE_CURRENCY)
            .select(F.col("from_currency").alias("_ccy"), F.col(rate_date_col).alias("_rate_date"), "rate")
            .dropDuplicates(["_ccy", "_rate_date"]))


def to_base(df, rates, amount_col, currency_col, out_col, date_col):
    """Left-join rates on currency and date; base-currency rows use rate 1."""
    joined = df.join(F.broadcast(rates),
                     (F.col(currency_col) == F.col("_ccy")) & (F.to_date(F.col(date_col)) == F.col("_rate_date")),
                     "left")
    rate = F.when(F.col(currency_col) == BASE_CURRENCY, F.lit(1)).otherwise(F.col("rate"))
    return (joined.withColumn(out_col, F.round(F.col(amount_col) * rate, 2).cast("decimal(18,2)"))
            .drop("_ccy", "_rate_date", "rate"))
