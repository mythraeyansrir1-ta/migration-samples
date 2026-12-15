"""Tests for the protected customer ids (synthmart.data_engineering.secure_ids)."""
import pytest

pytest.importorskip("Crypto")
pytest.importorskip("pyspark")

from synthmart.data_engineering import secure_ids as sid  # noqa: E402

IV = bytes(range(16))


@pytest.fixture()
def key():
    return sid.load_id_key("dev")


def test_ids_are_clear_in_dev_and_decrypted_in_prod(monkeypatch):
    monkeypatch.delenv("SYNTH_IDS_ENCRYPTED", raising=False)
    assert sid.id_expr("cust_id", "dev") == "cust_id"
    assert sid.id_expr("cust_id", "prod") == "synth_decrypt_id(cust_id)"
    monkeypatch.setenv("SYNTH_IDS_ENCRYPTED", "1")          # a dev run on a copy of the prod extract
    assert sid.id_expr("r.cust_id", "dev") == "synth_decrypt_id(r.cust_id)"


def test_key_is_derived_from_the_vault_passphrase(key):
    assert len(key) == 32
    assert key == sid.load_id_key("dev")


def test_round_trip_with_a_fresh_iv_per_value(key):
    a = sid.encrypt_value("C0000001", key)
    b = sid.encrypt_value("C0000001", key)
    assert a != b                                           # same id, different token: never join on tokens
    assert sid.decrypt_value(a, key) == sid.decrypt_value(b, key) == "C0000001"
    assert sid.encrypt_value("C0000001", key, IV) == sid.encrypt_value("C0000001", key, IV)
    assert sid.decrypt_value(None, key) is None and sid.encrypt_value(None, key) is None


def test_tokens_that_do_not_decrypt_raise(key):
    with pytest.raises(ValueError):
        sid.decrypt_value("C0000001", key)                  # a clear id where a token was expected
    with pytest.raises(ValueError):
        sid.decrypt_value(sid.encrypt_value("C0000001", key, IV), bytes(32))   # wrong key: bad padding


def test_decrypt_ids_keeps_names_and_order(spark, key):
    rows = [(sid.encrypt_value("C0000001", key), "RET", sid.encrypt_value("C0000001", key)),
            (sid.encrypt_value("C0000002", key), "COM", None)]
    df = spark.createDataFrame(rows, ["cust_id", "segment_cd", "prior_cust_id"])
    out = sid.decrypt_ids(df, ["cust_id", "prior_cust_id"], key)
    assert out.columns == ["cust_id", "segment_cd", "prior_cust_id"]
    assert sorted(tuple(r) for r in out.collect()) == [("C0000001", "RET", "C0000001"),
                                                        ("C0000002", "COM", None)]


def test_prepare_falls_back_to_the_python_udf_without_the_jar(spark, key, monkeypatch):
    monkeypatch.setenv("SYNTH_IDS_ENCRYPTED", "1")
    monkeypatch.setitem(sid._STATE, "registered", False)
    assert sid.prepare(spark, "dev") == "synth_decrypt_id"   # the local session has no jar: python fallback
    spark.createDataFrame([(sid.encrypt_value("C0000003", key),)], ["cust_id"]).createOrReplaceTempView("v_ids")
    got = spark.sql("SELECT %s AS cust_id FROM v_ids" % sid.id_expr("cust_id", "dev")).collect()
    assert [r.cust_id for r in got] == ["C0000003"]
