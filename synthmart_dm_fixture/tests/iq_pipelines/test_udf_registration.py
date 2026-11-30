import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import udf_registration as ur


@pytest.fixture(autouse=True)
def _reset_registered(monkeypatch):
    # module level cache of what was registered; start clean each test
    monkeypatch.setattr(ur, "_REGISTERED", set())


@pytest.mark.parametrize(
    "value,expected",
    [
        ("C00012345", "C*****345"),
        ("ABCDE", "A*CDE"),
        ("1234", "****"),
        ("", ""),
        (None, None),
        (987654321, "9*****321"),
    ],
)
def test_py_mask(value, expected):
    assert ur.py_mask(value) == expected


@pytest.mark.parametrize(
    "bal,band",
    [(None, None), (0, "A"), (999.99, "A"), (1000, "B"), (49999, "C"), (50000, "D"), (999999, "E"), (1e6, "F"),
     ("2500", "B")],
)
def test_py_bal_band(bal, band):
    assert ur.py_bal_band(bal) == band


def test_should_mask(monkeypatch):
    monkeypatch.delenv("IQ_DISABLE_MASK", raising=False)
    assert ur.should_mask("dev")
    assert ur.should_mask("sit")
    assert not ur.should_mask("prod")
    monkeypatch.setenv("IQ_DISABLE_MASK", "1")
    assert not ur.should_mask("dev")


def test_mask_expr(monkeypatch):
    monkeypatch.delenv("IQ_DISABLE_MASK", raising=False)
    assert ur.mask_expr("cust_id", "dev") == "synth_mask_acct(cust_id) AS cust_id"
    assert ur.mask_expr("cust_id", "prod") == "cust_id"


def test_register_udfs_records_sql(fake_spark):
    done = ur.register_udfs(fake_spark)
    assert done == ["synth_mask_acct", "synth_bal_band"]
    assert len(fake_spark.statements) == 2
    assert all("create temporary function" in s for s in fake_spark.statements)
    assert all("synth-hive-udfs-" + ur.UDF_JAR_VERSION + ".jar" in s for s in fake_spark.statements)


def test_register_only_once(fake_spark):
    ur.register_mask_udf(fake_spark)
    ur.register_mask_udf(fake_spark)
    assert len(fake_spark.statements) == 1


def test_unknown_udf_skipped(fake_spark, capsys):
    assert ur.register_udfs(fake_spark, names=["nope"]) == []
    assert "unknown udf nope" in capsys.readouterr().out


def test_missing_jar_does_not_raise(fake_spark_cls, capsys):
    # on the local docker image the jar is missing and spark.sql raises; registration is skipped
    class _NoJar(fake_spark_cls):
        def sql(self, stmt):
            raise RuntimeError("java.io.FileNotFoundException: jar not found")

    assert ur.register_udfs(_NoJar(), names=["synth_bal_band"]) == []
    assert "could not register synth_bal_band" in capsys.readouterr().out


def test_mask_matches_python_fallback_length():
    # the Hive UDF and py_mask must keep the id length so the IQ column width does not change
    for v in ["C00012345", "A1", "123456789012", "XYZ12"]:
        assert len(ur.py_mask(v)) == len(v)


def test_mask_keeps_prefix_and_last_three():
    m = ur.py_mask("C00098765")
    assert m[0] == "C" and m[-3:] == "765"
    assert set(m[1:-3]) == {"*"}


@pytest.mark.parametrize("env,expected", [("dev", True), ("sit", True), ("uat", True), ("prod", False),
                                          ("PROD", True)])
def test_should_mask_env_names(env, expected, monkeypatch):
    # note: environment names are case sensitive, "PROD" gets masked
    monkeypatch.delenv("IQ_DISABLE_MASK", raising=False)
    assert ur.should_mask(env) is expected


def test_band_edges_monotonic():
    edges = [0, 999.99, 1000, 9999.99, 10000, 49999.99, 50000, 249999.99, 250000, 999999.99, 1000000]
    bands = [ur.py_bal_band(b) for b in edges]
    assert bands == sorted(bands)


def test_negative_balance_band():
    # overdrawn customers land in band A
    assert ur.py_bal_band(-500) == "A"


def test_register_subset_order(fake_spark):
    done = ur.register_udfs(fake_spark, names=["synth_bal_band", "synth_mask_acct"])
    assert done == ["synth_bal_band", "synth_mask_acct"]
    assert "BalanceBand" in fake_spark.statements[0]
