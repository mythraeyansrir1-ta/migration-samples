"""Python UDFs shared by ingestion and feature jobs.

The plain functions are unit-tested directly; ``register_udfs`` exposes them to
Spark SQL so HiveQL in sql/staging can call ``synth_mask_email(email)``.
"""

import hashlib
import re

from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

_NON_DIGIT = re.compile(r"\D+")


def mask_email(email):
    if not email or "@" not in email:
        return None
    local, domain = email.split("@", 1)
    return (local[:1] + "***@" + domain).lower()


def normalize_phone(phone):
    if phone is None:
        return None
    digits = _NON_DIGIT.sub("", phone)
    if len(digits) < 7:
        return None
    return "+" + digits


def amount_bucket(amount):
    if amount is None:
        return None
    amount = float(amount)
    for upper, label in ((10, "XS"), (100, "S"), (1000, "M"), (10000, "L")):
        if abs(amount) < upper:
            return label
    return "XL"


def stable_hash(*values):
    joined = "|".join("" if v is None else str(v) for v in values)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


mask_email_udf = udf(mask_email, StringType())
normalize_phone_udf = udf(normalize_phone, StringType())
amount_bucket_udf = udf(amount_bucket, StringType())


def register_udfs(spark):
    spark.udf.register("synth_mask_email", mask_email, StringType())
    spark.udf.register("synth_normalize_phone", normalize_phone, StringType())
    spark.udf.register("synth_amount_bucket", amount_bucket, StringType())
