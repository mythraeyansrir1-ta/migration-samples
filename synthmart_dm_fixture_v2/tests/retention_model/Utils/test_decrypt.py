import os
import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import SparkMock, install_mocks, load_module, rm_file

# decrypt.py has no imports at all; the Hive UDF default.decrypt is resolved by the metastore at run time
_MOCKED = [
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["pyspark"].sql = mocks["pyspark.sql"]
    mocks["pyspark.sql"].functions = mocks["pyspark.sql.functions"]
    mod = load_module(rm_file("Utils", "decrypt.py"))
    return mod, mocks


@pytest.fixture
def dec(monkeypatch):
    mod, _ = _load(monkeypatch)
    return mod.decrypt


# ------------------------------------------------------------------------------------------------------
# expression list (fake frame)
# ------------------------------------------------------------------------------------------------------
def test_function_exists(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "decrypt")
    assert callable(mod.decrypt)


def test_single_column(dec, fake_df_cls):
    df = fake_df_cls([("cust_key", "string"), ("unq_id_in_src_sys", "string"), ("ra_prodcode", "string")])
    out = dec(df, ["unq_id_in_src_sys"])
    assert out is df
    assert df.exprs == ["`cust_key`", "default.decrypt(unq_id_in_src_sys) as unq_id_in_src_sys", "`ra_prodcode`"]


def test_column_order_kept(dec, fake_df_cls):
    names = ["z", "unq_id_in_src_sys", "a", "m"]
    df = fake_df_cls([(n, "string") for n in names])
    dec(df, ["unq_id_in_src_sys"])
    assert [e.split(" as ")[-1].strip("`") for e in df.exprs] == names


def test_several_columns(dec, fake_df_cls):
    df = fake_df_cls([("tax_id", "string"), ("ar_unq_id_in_src_sys", "string"), ("unq_id_in_src_sys", "string")])
    dec(df, ["ar_unq_id_in_src_sys", "unq_id_in_src_sys"])
    assert df.exprs[0] == "`tax_id`"
    assert df.exprs[1] == "default.decrypt(ar_unq_id_in_src_sys) as ar_unq_id_in_src_sys"
    assert df.exprs[2] == "default.decrypt(unq_id_in_src_sys) as unq_id_in_src_sys"


def test_no_columns_is_identity_select(dec, fake_df_cls):
    df = fake_df_cls([("a", "string"), ("b", "int")])
    dec(df, [])
    assert df.exprs == ["`a`", "`b`"]


def test_unknown_column_ignored(dec, fake_df_cls):
    df = fake_df_cls([("a", "string")])
    dec(df, ["not_there"])
    assert df.exprs == ["`a`"]


def test_cols_may_be_a_tuple(dec, fake_df_cls):
    df = fake_df_cls([("a", "string"), ("unq_id_in_src_sys", "string")])
    dec(df, ("unq_id_in_src_sys",))
    assert df.exprs[1].startswith("default.decrypt(")


def test_cols_as_string_matches_substrings(dec, fake_df_cls):
    # "c in cols" on a string is a substring test: a bare string decrypts every column it contains
    df = fake_df_cls([("unq_id", "string"), ("id", "string"), ("x", "string")])
    dec(df, "unq_id")
    assert df.exprs[0] == "default.decrypt(unq_id) as unq_id"
    assert df.exprs[1] == "default.decrypt(id) as id"
    assert df.exprs[2] == "`x`"


def test_backticks_protect_odd_names(dec, fake_df_cls):
    df = fake_df_cls([("count(1)", "bigint"), ("prediction (output)", "double")])
    dec(df, [])
    assert df.exprs == ["`count(1)`", "`prediction (output)`"]


def test_decrypt_expression_is_not_backticked(dec, fake_df_cls):
    df = fake_df_cls([("unq_id_in_src_sys", "string")])
    dec(df, ["unq_id_in_src_sys"])
    assert "`" not in df.exprs[0]


def test_decrypted_column_keeps_its_name(dec, fake_df_cls):
    df = fake_df_cls([("ar_unq_id_in_src_sys", "string"), ("_encrypted_id", "string")])
    dec(df, ["ar_unq_id_in_src_sys"])
    # features.cust_account_no keeps the encrypted copy in _encrypted_id for the join back
    assert df.exprs == ["default.decrypt(ar_unq_id_in_src_sys) as ar_unq_id_in_src_sys", "`_encrypted_id`"]


@pytest.mark.parametrize("n", [1, 5, 40])
def test_wide_frames(dec, fake_df_cls, n):
    cols = ["c%d" % i for i in range(n)] + ["unq_id_in_src_sys"]
    df = fake_df_cls([(c, "string") for c in cols])
    dec(df, ["unq_id_in_src_sys"])
    assert len(df.exprs) == n + 1
    assert sum(e.startswith("default.decrypt") for e in df.exprs) == 1


@pytest.mark.parametrize("col", ["unq_id_in_src_sys", "ar_unq_id_in_src_sys", "tax_id", "web_banking_nbr"])
def test_any_column_can_be_decrypted(dec, fake_df_cls, col):
    df = fake_df_cls([("cust_key", "string"), (col, "string")])
    dec(df, [col])
    assert df.exprs == ["`cust_key`", "default.decrypt(%s) as %s" % (col, col)]


def test_input_frame_columns_untouched(dec, fake_df_cls):
    df = fake_df_cls([("a", "string"), ("unq_id_in_src_sys", "string")])
    before = list(df.columns)
    dec(df, ["unq_id_in_src_sys"])
    assert df.columns == before
    assert df.renames == []


def test_udf_is_qualified_with_default_database(dec, fake_df_cls):
    df = fake_df_cls([("unq_id_in_src_sys", "string")])
    dec(df, ["unq_id_in_src_sys"])
    assert df.exprs[0].startswith("default.decrypt(")
    assert "decrypt(decrypt" not in df.exprs[0]


def test_one_select_only(dec):
    df = SparkMock(name="df")
    df.columns = ["a", "unq_id_in_src_sys"]
    out = dec(df, ["unq_id_in_src_sys"])
    df.selectExpr.assert_called_once_with("`a`", "default.decrypt(unq_id_in_src_sys) as unq_id_in_src_sys")
    assert out is df.selectExpr.return_value
    assert not df.withColumn.called


def test_mocked_frame_without_columns(dec):
    df = SparkMock(name="df")
    df.columns = []
    dec(df, ["unq_id_in_src_sys"])
    df.selectExpr.assert_called_once_with()


# ------------------------------------------------------------------------------------------------------
# how the chain uses it
# ------------------------------------------------------------------------------------------------------
def test_callers_use_list_arguments():
    feats = open(rm_file("features.py")).read()
    assert 'decrypt(distinct_ids, ["ar_unq_id_in_src_sys"])' in feats
    assert 'decrypt(df2, ["unq_id_in_src_sys"])' in feats


def test_only_distinct_ids_are_decrypted():
    feats = open(rm_file("features.py")).read()
    body = feats.split("def cust_account_no")[1].split("def customer_address_change")[0]
    live = "\n".join(l for l in body.splitlines() if not l.strip().startswith("#"))
    assert 'select("ar_unq_id_in_src_sys").distinct()' in live
    assert "decrypt(df5" not in live


def test_old_version_commented_out():
    src = open(rm_file("Utils", "decrypt.py")).read()
    assert "# def decrypt(df, cols):" in src
    assert src.count("def decrypt(") == 2


def test_jar_comment_mentions_hdfs_only_in_comments():
    src = open(rm_file("Utils", "decrypt.py")).read()
    for line in src.splitlines():
        if "hdfs://" in line:
            assert line.lstrip().startswith("#")


def test_module_has_no_imports():
    src = open(rm_file("Utils", "decrypt.py")).read()
    code = [l for l in src.splitlines() if l and not l.lstrip().startswith("#")]
    assert not any(l.startswith(("import ", "from ")) for l in code)


# ------------------------------------------------------------------------------------------------------
# tiny local Spark
# ------------------------------------------------------------------------------------------------------
@pytest.mark.spark
def test_real_spark_identity_without_cols(spark):
    from synthmart.retention_model.Utils.decrypt import decrypt
    df = spark.createDataFrame([("K1", "E1", "DD")], "cust_key string, unq_id_in_src_sys string, ra_prodcode string")
    out = decrypt(df, [])
    assert out.columns == df.columns
    assert out.collect()[0].asDict() == {"cust_key": "K1", "unq_id_in_src_sys": "E1", "ra_prodcode": "DD"}


@pytest.mark.spark
def test_real_spark_odd_column_names(spark):
    from synthmart.retention_model.Utils.decrypt import decrypt
    df = spark.createDataFrame([(1, 2.0)], "`count(1)` bigint, `prediction (output)` double")
    out = decrypt(df, [])
    assert out.columns == ["count(1)", "prediction (output)"]


@pytest.mark.spark
def test_real_spark_needs_the_hive_udf(spark):
    # no metastore function default.decrypt in a plain local session: analysis fails
    from synthmart.retention_model.Utils.decrypt import decrypt
    df = spark.createDataFrame([("E1",)], "unq_id_in_src_sys string")
    with pytest.raises(Exception) as exc:
        decrypt(df, ["unq_id_in_src_sys"]).collect()
    assert "decrypt" in str(exc.value).lower()


@pytest.mark.spark
def test_real_spark_join_back_pattern(spark):
    # the cust_account_no pattern with upper() standing in for default.decrypt:
    # distinct ids, keep the encrypted copy, "decrypt", join back on the copy
    import pyspark.sql.functions as F
    df5 = spark.createDataFrame([("K1", "e1", "DD"), ("K2", "e1", "DD"), ("K3", "e2", "TD")],
                                "cust_key string, ar_unq_id_in_src_sys string, ra_prodcode string")
    distinct_ids = df5.select("ar_unq_id_in_src_sys").distinct()
    distinct_ids = distinct_ids.withColumn("_encrypted_id", F.col("ar_unq_id_in_src_sys"))
    decrypted = distinct_ids.select(F.upper("ar_unq_id_in_src_sys").alias("ar_unq_id_in_src_sys"), "_encrypted_id")
    res = df5.join(decrypted, df5.ar_unq_id_in_src_sys == decrypted._encrypted_id, "left") \
        .select(df5.cust_key, decrypted.ar_unq_id_in_src_sys, df5.ra_prodcode)
    got = sorted((r[0], r[1]) for r in res.collect())
    assert got == [("K1", "E1"), ("K2", "E1"), ("K3", "E2")]
    # two ids to decrypt for three accounts
    assert distinct_ids.count() == 2


def test_always_true():
    assert True
