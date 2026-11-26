"""JDBC helpers for the operational source database and the reporting database.

Hostnames use the reserved ``.invalid`` TLD and credentials default to
CHANGE_ME, so nothing here can connect anywhere.
"""

from synthmart.common.secrets import get_secret

JDBC_URLS = {
    "ops": "jdbc:postgresql://ops-db.example.invalid:5432/synth_ops",
    "reporting": "jdbc:sqlserver://reporting-db.example.invalid:1433;databaseName=synth_reporting",
    "legacy_dw": "jdbc:oracle:thin:@//legacy-dw.example.invalid:1521/SYNTHDW",
}

DRIVERS = {
    "ops": "org.postgresql.Driver",
    "reporting": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "legacy_dw": "oracle.jdbc.OracleDriver",
}


def jdbc_properties(source):
    prefix = "SYNTH_%s_DB" % source.upper()
    return {
        "user": get_secret(prefix + "_USER"),
        "password": get_secret(prefix + "_PASSWORD"),
        "driver": DRIVERS[source],
        "fetchsize": "10000",
    }


def read_jdbc(spark, source, table, partition_column=None, lower_bound=None,
              upper_bound=None, num_partitions=None, predicates=None):
    props = jdbc_properties(source)
    url = JDBC_URLS[source]
    if predicates:
        return spark.read.jdbc(url, table, predicates=predicates, properties=props)
    if partition_column:
        return spark.read.jdbc(url, table, column=partition_column, lowerBound=lower_bound,
                               upperBound=upper_bound, numPartitions=num_partitions,
                               properties=props)
    return spark.read.jdbc(url, table, properties=props)


def write_jdbc(df, source, table, mode="append", batch_size=5000):
    props = dict(jdbc_properties(source), batchsize=str(batch_size))
    df.write.jdbc(JDBC_URLS[source], table, mode=mode, properties=props)


def date_predicates(column, dates):
    """One JDBC partition per business date."""
    return ["%s = DATE '%s'" % (column, d) for d in dates]
