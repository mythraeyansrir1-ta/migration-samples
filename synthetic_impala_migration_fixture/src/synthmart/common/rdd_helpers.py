"""RDD-level helpers kept from the original Spark 1.6 code base.

Several jobs still parse text with ``sc.textFile`` + ``map`` because the
landing files contain ragged rows that the CSV reader rejects.
"""


def parse_delimited(line, sep, n_fields):
    """Split a line; pad short rows with None, return None for over-long rows."""
    parts = line.rstrip("\r\n").split(sep)
    if len(parts) > n_fields:
        return None
    return tuple(parts + [None] * (n_fields - len(parts)))


def is_header(line, first_field):
    return line.startswith(first_field)


def parse_text_rdd(sc, path, sep, n_fields, header_field=None, min_partitions=None):
    rdd = sc.textFile(path, minPartitions=min_partitions) if min_partitions else sc.textFile(path)
    if header_field:
        rdd = rdd.filter(lambda l: not is_header(l, header_field))
    return rdd.map(lambda l: parse_delimited(l, sep, n_fields))


def split_good_bad(rdd):
    good = rdd.filter(lambda r: r is not None)
    bad = rdd.filter(lambda r: r is None)
    return good, bad


def with_surrogate_keys(rdd, offset=0):
    """zipWithIndex based surrogate keys (stable only for a fixed input ordering)."""
    return rdd.zipWithIndex().map(lambda pair: (pair[1] + offset + 1,) + tuple(pair[0]))


def sum_by_key(rdd):
    return rdd.reduceByKey(lambda a, b: a + b)
