"""Token features from interaction tags via a Python UDF."""

import re

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

_TOKEN = re.compile(r"[a-z0-9]+")
STOPWORDS = frozenset(["the", "a", "an", "and", "or", "of", "to", "in"])


def tokenize(text):
    if not text:
        return []
    return [t for t in _TOKEN.findall(text.lower()) if t not in STOPWORDS and len(t) > 1]


def tokenize_tags(tags):
    out = []
    for tag in tags or []:
        for token in tokenize(tag.replace("_", " ")):
            if token not in out:
                out.append(token)
    return out


tokenize_tags_udf = F.udf(tokenize_tags, ArrayType(StringType()))


def add_tag_tokens(df, column="tags", output="tag_tokens"):
    return df.withColumn(output, tokenize_tags_udf(F.col(column)))
