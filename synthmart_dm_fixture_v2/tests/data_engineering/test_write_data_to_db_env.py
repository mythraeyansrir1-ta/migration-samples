import pytest
pytest.importorskip("pyspark")
from synthmart.data_engineering import utils as de_utils


class _FakeDF(object):
    # only .columns is touched on the DRY_RUN path; .write blows up if anything tries to load
    columns = ["cust_id", "CBM", "total_bal"]

    @property
    def write(self):
        raise AssertionError("df.write used in DRY_RUN")


def test_dry_run_returns_target(dry_run, capsys):
    target = de_utils.write_data_to_db_env(_FakeDF(), "IQ_CustomerSummary", "dev", "/home/workbench")
    assert target == "dbo.IQ_CustomerSummary"
    out = capsys.readouterr().out
    assert "DRY_RUN: would write 3 columns to dbo.IQ_CustomerSummary (dev)" in out


def test_default_env_is_dry(monkeypatch, capsys):
    monkeypatch.delenv("DRY_RUN", raising=False)
    de_utils.write_data_to_db_env(_FakeDF(), "IQ_RMBook", "dev", "/h", mode="append")
    assert "DRY_RUN" in capsys.readouterr().out


def test_dry_run_helper(monkeypatch):
    monkeypatch.setenv("DRY_RUN", "1")
    assert de_utils._dry_run() is True
    monkeypatch.setenv("DRY_RUN", "0")
    assert de_utils._dry_run() is False
    monkeypatch.setenv("DRY_RUN", "yes")
    assert de_utils._dry_run() is True


def test_with_spark_frame(spark, dry_run, capsys):
    df = spark.createDataFrame([("C1", 10.0)], ["cust_id", "total_bal"])
    assert de_utils.write_data_to_db_env(df, "IQ_Test", "dev", "/h") == "dbo.IQ_Test"
    assert "2 columns" in capsys.readouterr().out


# def test_write_data_to_db_env_prod():
#     # only works from the edge node with the sql server jar
#     os.environ["DRY_RUN"] = "0"
#     write_data_to_db_env(df, "IQ_Test", "prod", "/home/workbench")


# ------------------------------------------------------------
# moved in from test_sql_server_properties.py
def test_url_and_props_dev():
    url, props = de_utils.get_sql_server_properties("dev", "/home/workbench")
    assert url.startswith("jdbc:sqlserver://")
    assert ".invalid:1433" in url
    assert "encrypt=true" in url
    assert props["driver"] == de_utils.SQL_SERVER_DRIVER
    assert props["password"] == "CHANGE_ME"
    assert props["home_path"] == "/home/workbench"


def test_prod_uses_prod_db(monkeypatch):
    # pin the config so a local config/prod.yaml does not change the answer
    monkeypatch.setattr(de_utils, "get_config", lambda env: {
        "sql_server_host": "sqlsrv-mart-prod.synthcorp.invalid",
        "sql_server_db": "SynthIQ",
        "service_user": "svc_synthmart_prod",
        "vault_folder": "synthmart/prod",
    })
    url, props = de_utils.get_sql_server_properties("prod", "/tmp")
    assert "databaseName=SynthIQ;" in url
    assert props["user"] == "svc_synthmart_prod"


def test_secret_lookup_args(monkeypatch):
    calls = []
    monkeypatch.setattr(de_utils, "get_secret", lambda *a: calls.append(a) or "CHANGE_ME_X")
    _, props = de_utils.get_sql_server_properties("dev", "/h")
    assert props["password"] == "CHANGE_ME_X"
    assert calls[0][2] == "dev"
    assert calls[0][3] == "SYNTH_VAULT_API_KEY"


def test_batchsize_is_string():
    _, props = de_utils.get_sql_server_properties("dev", "/h")
    assert isinstance(props["batchsize"], str)


def test_driver_constants():
    assert de_utils.SQL_SERVER_DRIVER.startswith("com.microsoft")
    assert de_utils.ORACLE_DRIVER.startswith("oracle.jdbc")
    assert de_utils.MSSQL_JAR.endswith(".jar")
