from synthmart.common import jdbc_utils as ju


class FakeReader(object):
    def __init__(self):
        self.calls = []

    def jdbc(self, url, table, **kwargs):
        self.calls.append((url, table, kwargs))
        return "df"


class FakeSpark(object):
    def __init__(self):
        self.read = FakeReader()


def test_urls_are_placeholders_only():
    for url in ju.JDBC_URLS.values():
        assert ".example.invalid" in url
    assert set(ju.JDBC_URLS) == set(ju.DRIVERS)


def test_properties_default_to_change_me(monkeypatch):
    monkeypatch.delenv("SYNTH_OPS_DB_USER", raising=False)
    monkeypatch.delenv("SYNTH_OPS_DB_PASSWORD", raising=False)
    props = ju.jdbc_properties("ops")
    assert props["user"] == "CHANGE_ME" and props["password"] == "CHANGE_ME"
    assert props["driver"] == "org.postgresql.Driver"


def test_properties_read_environment(monkeypatch):
    monkeypatch.setenv("SYNTH_REPORTING_DB_USER", "svc_reporting_test")
    assert ju.jdbc_properties("reporting")["user"] == "svc_reporting_test"


def test_read_jdbc_partitioned_and_predicates():
    spark = FakeSpark()
    ju.read_jdbc(spark, "ops", "ops.merchant", partition_column="merchant_num",
                 lower_bound=1, upper_bound=100000, num_partitions=8)
    url, table, kwargs = spark.read.calls[-1]
    assert url == ju.JDBC_URLS["ops"] and table == "ops.merchant"
    assert kwargs["numPartitions"] == 8 and kwargs["column"] == "merchant_num"

    preds = ju.date_predicates("business_date", ["2024-03-30", "2024-03-31"])
    assert preds == ["business_date = DATE '2024-03-30'", "business_date = DATE '2024-03-31'"]
    ju.read_jdbc(spark, "ops", "ops.branch", predicates=preds)
    assert spark.read.calls[-1][2]["predicates"] == preds


def test_write_jdbc_adds_batch_size():
    captured = {}

    class FakeWriter(object):
        def jdbc(self, url, table, mode=None, properties=None):
            captured.update(url=url, table=table, mode=mode, properties=properties)

    class FakeDF(object):
        write = FakeWriter()

    ju.write_jdbc(FakeDF(), "reporting", "dbo.customer_360", mode="overwrite", batch_size=1000)
    assert captured["mode"] == "overwrite"
    assert captured["properties"]["batchsize"] == "1000"
