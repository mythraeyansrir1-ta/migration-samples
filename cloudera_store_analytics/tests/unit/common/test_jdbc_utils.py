"""Tests for store_analytics.common.jdbc_utils with the Spark reader/writer chain mocked."""
import datetime
from unittest import mock

import pytest

from store_analytics.common import jdbc_utils
from store_analytics.common.exceptions import ConfigError

CONFIG = {
    "jdbc": {
        "credential_provider_path": "jceks://hdfs/apps/synthmart/secrets/synthmart.jceks",
        "sources": {
            "crm": {"url": "jdbc:oracle:thin:@//crm-db.synthmart.example:1521/CRMPRD",
                    "driver": "oracle.jdbc.OracleDriver", "user": "svc_crm_reader",
                    "password_alias": "crm.db.password", "fetchsize": 10000},
            "erp": {"url": "jdbc:sqlserver://erp-db.synthmart.example:1433;databaseName=ERP_PROD",
                    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver", "user": "svc_erp_reader",
                    "password_alias": "erp.db.password", "fetchsize": 5000, "query_timeout": 600,
                    "properties": {"encrypt": "true"}},
            "reporting": {"url": "jdbc:postgresql://reporting-db.synthmart.example:5432/reporting",
                          "driver": "org.postgresql.Driver", "user": "svc_report_writer",
                          "password_alias": "reporting.db.password", "batchsize": 2000,
                          "max_write_connections": 4},
            "broken": {"url": "jdbc:postgresql://x.synthmart.example/db", "driver": "org.postgresql.Driver"},
        },
    }
}


@pytest.fixture(autouse=True)
def resolved_aliases(monkeypatch):
    """Resolve aliases to a recognisable marker instead of touching env vars or keystores."""
    lookups = []

    def fake_get_password(alias, config=None, spark=None):
        lookups.append((alias, spark))
        return "resolved:%s" % alias

    monkeypatch.setattr(jdbc_utils, "get_password", fake_get_password)
    return lookups


class FakeReader(object):
    def __init__(self):
        self.format_name = None
        self.options_used = {}
        self.jdbc_args = None

    def format(self, name):
        self.format_name = name
        return self

    def options(self, **kwargs):
        self.options_used.update(kwargs)
        return self

    def load(self):
        return "dataframe"

    def jdbc(self, url, table, predicates=None, properties=None):
        self.jdbc_args = {"url": url, "table": table, "predicates": predicates, "properties": properties}
        return "dataframe-from-predicates"


class FakeSpark(object):
    def __init__(self):
        self.read = FakeReader()


def test_jdbc_options_resolves_password_alias(resolved_aliases):
    opts = jdbc_utils.jdbc_options("crm", CONFIG)
    assert opts["url"] == "jdbc:oracle:thin:@//crm-db.synthmart.example:1521/CRMPRD"
    assert opts["driver"] == "oracle.jdbc.OracleDriver"
    assert opts["user"] == "svc_crm_reader"
    assert opts["password"] == "resolved:crm.db.password"
    assert opts["fetchsize"] == "10000"
    assert opts["oracle.jdbc.timezoneAsRegion"] == "false"
    assert resolved_aliases == [("crm.db.password", None)]


def test_jdbc_options_optional_settings_and_properties():
    opts = jdbc_utils.jdbc_options("erp", CONFIG)
    assert opts["queryTimeout"] == "600"
    assert opts["encrypt"] == "true"
    assert opts["applicationName"] == "synthmart-store-analytics"


def test_jdbc_options_errors():
    with pytest.raises(ConfigError, match="unknown JDBC source"):
        jdbc_utils.jdbc_options("warehouse", CONFIG)
    with pytest.raises(ConfigError, match="missing user, password_alias"):
        jdbc_utils.jdbc_options("broken", CONFIG)
    with pytest.raises(ConfigError):
        jdbc_utils.jdbc_options("crm", {"jdbc": {}})
    with pytest.raises(ConfigError):
        jdbc_utils.jdbc_options("crm", None)


def test_jdbc_options_with_job_config_object():
    config = mock.MagicMock()
    config.get.side_effect = lambda key, default=None: CONFIG.get(key, default)
    assert jdbc_utils.jdbc_options("erp", config)["user"] == "svc_erp_reader"


def test_read_plain_table():
    spark = FakeSpark()
    assert jdbc_utils.read_jdbc_table(spark, "erp", "dbo.store_master", CONFIG) == "dataframe"
    assert spark.read.format_name == "jdbc"
    assert spark.read.options_used["dbtable"] == "dbo.store_master"
    assert spark.read.options_used["password"] == "resolved:erp.db.password"
    assert "partitionColumn" not in spark.read.options_used


def test_read_query_is_wrapped_as_subquery(resolved_aliases):
    spark = FakeSpark()
    jdbc_utils.read_jdbc_table(spark, "finance_like", "SELECT 1 FROM dual;", {"jdbc": {"sources": {
        "finance_like": dict(CONFIG["jdbc"]["sources"]["reporting"])}}})
    assert spark.read.options_used["dbtable"] == "(SELECT 1 FROM dual) q"
    assert resolved_aliases[-1] == ("reporting.db.password", spark)


def test_read_partitioned_by_date_column():
    spark = FakeSpark()
    jdbc_utils.read_jdbc_table(spark, "erp", "dbo.supplier_master", CONFIG, partition_column="updated_dt",
                               lower_bound=datetime.date(2019, 1, 1), upper_bound=datetime.datetime(2024, 1, 15, 6, 30),
                               num_partitions=8)
    opts = spark.read.options_used
    assert opts["partitionColumn"] == "updated_dt"
    assert opts["lowerBound"] == "2019-01-01"
    assert opts["upperBound"] == "2024-01-15 06:30:00"
    assert opts["numPartitions"] == "8"


def test_read_partition_column_requires_bounds():
    with pytest.raises(ValueError):
        jdbc_utils.read_jdbc_table(FakeSpark(), "erp", "dbo.store_master", CONFIG, partition_column="store_nbr")


def test_read_with_predicates():
    spark = FakeSpark()
    predicates = ["region_cd = 'R01'", "region_cd = 'R02'"]
    result = jdbc_utils.read_jdbc_table(spark, "crm", "CRM.CUSTOMER_MASTER_V", CONFIG, predicates=predicates)
    assert result == "dataframe-from-predicates"
    args = spark.read.jdbc_args
    assert args["table"] == "CRM.CUSTOMER_MASTER_V"
    assert args["predicates"] == predicates
    assert "url" not in args["properties"] and args["properties"]["user"] == "svc_crm_reader"
    with pytest.raises(ValueError):
        jdbc_utils.read_jdbc_table(spark, "crm", "CRM.CUSTOMER_MASTER_V", CONFIG, predicates=predicates,
                                   partition_column="x", lower_bound=1, upper_bound=2, num_partitions=2)


@pytest.mark.parametrize("bad", ["dbo.store_master; DROP TABLE x", "a.b.c.d", "", "store master"])
def test_read_rejects_unsafe_table_names(bad):
    with pytest.raises(ValueError):
        jdbc_utils.read_jdbc_table(FakeSpark(), "erp", bad, CONFIG)


def test_read_accepts_prebuilt_pushdown():
    spark = FakeSpark()
    pushdown = jdbc_utils.build_pushdown_query("fin.daily_fx_rates", ["rate_dt", "from_currency_cd", "rate"],
                                               where="rate_dt >= '2024-01-01'", alias="fx")
    jdbc_utils.read_jdbc_table(spark, "erp", pushdown, CONFIG)
    assert spark.read.options_used["dbtable"] == pushdown


def test_build_pushdown_query():
    assert jdbc_utils.build_pushdown_query("dbo.store_master") == "(SELECT * FROM dbo.store_master) q"
    assert jdbc_utils.build_pushdown_query("CRM.CUSTOMER_MASTER_V", ["CUSTOMER_REF", "LOYALTY_ID"],
                                           where="UPDATED_TS >= SYSDATE - 1", alias="c") == \
        "(SELECT CUSTOMER_REF, LOYALTY_ID FROM CRM.CUSTOMER_MASTER_V WHERE UPDATED_TS >= SYSDATE - 1) c"
    with pytest.raises(ValueError):
        jdbc_utils.build_pushdown_query("dbo.t", ["ok", "bad col"])
    with pytest.raises(ValueError):
        jdbc_utils.build_pushdown_query("dbo.t", [])
    with pytest.raises(ValueError):
        jdbc_utils.build_pushdown_query("dbo.t", alias="q x")
    with pytest.raises(ValueError):
        jdbc_utils.build_pushdown_query("dbo.t;--")


def _writer_df():
    df = mock.MagicMock()
    writer = df.write.format.return_value
    writer.options.return_value = writer
    writer.mode.return_value = writer
    return df, writer


def test_write_jdbc_table_overwrite_with_truncate():
    df, writer = _writer_df()
    summary = jdbc_utils.write_jdbc_table(df, "reporting", "crm.customer_scores", CONFIG, mode="overwrite",
                                          truncate=True)
    df.write.format.assert_called_once_with("jdbc")
    opts = writer.options.call_args[1]
    assert opts["dbtable"] == "crm.customer_scores"
    assert opts["truncate"] == "true"
    assert opts["batchsize"] == "2000"
    assert opts["numPartitions"] == "4"
    assert opts["reWriteBatchedInserts"] == "true"
    assert opts["password"] == "resolved:reporting.db.password"
    assert "fetchsize" not in opts
    writer.mode.assert_called_once_with("overwrite")
    writer.save.assert_called_once_with()
    assert summary == {"source": "reporting", "table": "crm.customer_scores", "mode": "overwrite",
                       "batchsize": 2000, "num_partitions": 4, "truncate": True}


def test_write_jdbc_table_append_ignores_truncate(caplog):
    df, writer = _writer_df()
    summary = jdbc_utils.write_jdbc_table(df, "reporting", "ecom.product_recommendations", CONFIG,
                                          batch_size=500, truncate=True)
    opts = writer.options.call_args[1]
    assert "truncate" not in opts
    assert opts["batchsize"] == "500"
    assert summary["truncate"] is False
    assert "only applies to overwrite" in caplog.text


def test_write_jdbc_table_validates_mode_and_table():
    df, _ = _writer_df()
    with pytest.raises(ValueError):
        jdbc_utils.write_jdbc_table(df, "reporting", "crm.customer_scores", CONFIG, mode="upsert")
    with pytest.raises(ValueError):
        jdbc_utils.write_jdbc_table(df, "reporting", "crm.customer_scores where 1=1", CONFIG)


def test_query_bounds_uses_single_row_aggregate():
    spark = mock.MagicMock()
    loaded = spark.read.format.return_value.options.return_value.load.return_value
    loaded.collect.return_value = [(datetime.date(2019, 1, 1), datetime.date(2024, 1, 15))]
    low, high = jdbc_utils.query_bounds(spark, "erp", "dbo.supplier_master", "updated_dt", CONFIG)
    assert (low, high) == (datetime.date(2019, 1, 1), datetime.date(2024, 1, 15))
    dbtable = spark.read.format.return_value.options.call_args[1]["dbtable"]
    assert dbtable == "(SELECT MIN(updated_dt) lo, MAX(updated_dt) hi FROM dbo.supplier_master) b"
    with pytest.raises(ValueError):
        jdbc_utils.query_bounds(spark, "erp", "dbo.supplier_master", "x) y", CONFIG)


def test_suggest_num_partitions_and_mask_url():
    assert jdbc_utils.suggest_num_partitions(None) == 1
    assert jdbc_utils.suggest_num_partitions(1200000) == 3
    assert jdbc_utils.suggest_num_partitions(10 ** 9) == 64
    marker = "zz-masking-marker-zz"
    url = "jdbc:sqlserver://erp-db.synthmart.example:1433;databaseName=ERP_PROD;password=%s;" % marker
    masked = jdbc_utils.mask_jdbc_url(url)
    assert marker not in masked
    assert masked.startswith("jdbc:sqlserver://erp-db.synthmart.example:1433;databaseName=ERP_PROD;")
