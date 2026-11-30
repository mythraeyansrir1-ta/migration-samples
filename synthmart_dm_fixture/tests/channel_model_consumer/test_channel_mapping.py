import pytest
from synthmart.channel_model_consumer import channel_mapping as cm
from synthmart.channel_model_consumer.constants import UNK
pytest.importorskip("pyspark")


@pytest.mark.parametrize(
    "code,device,expected",
    [
        ("MOB", None, "MOB"),
        ("app", None, "MOB"),
        (" olb ", None, "WEB"),
        ("WEB", "ios", "MOB"),
        ("WEB", "Android", "MOB"),
        ("WEB", "desktop", "WEB"),
        ("CHAT", "mobile_web", "MOB"),
        ("IVR", None, "CALL"),
        ("SMOKE_SIGNAL", None, UNK),
        (None, "ios", UNK),
    ],
)
def test_map_event_channel(code, device, expected):
    assert cm.map_event_channel(code, device) == expected


@pytest.mark.parametrize(
    "code,expected",
    [("ATM", "ATM"), ("itm", "ATM"), ("TELLER", "BR"), ("RDC", "MOB"), ("POS", None), ("XYZ", None), (None, None)],
)
def test_map_txn_channel(code, expected):
    assert cm.map_txn_channel(code) == expected


def test_is_valid_channel():
    assert cm.is_valid_channel("MOB")
    assert not cm.is_valid_channel(UNK)
    assert not cm.is_valid_channel(None)


def test_top_two():
    assert cm.top_two({"MOB": 5, "WEB": 9, "BR": 1}) == ("WEB", "MOB")


def test_top_two_tie_uses_channel_order():
    assert cm.top_two({"BR": 3, "MOB": 3}) == ("MOB", "BR")


def test_top_two_single_and_empty():
    assert cm.top_two({"ATM": 2}) == ("ATM", None)
    assert cm.top_two({}) == (UNK, None)
    # zeros and unknown channels are ignored
    assert cm.top_two({"MOB": 0, "XX": 7}) == (UNK, None)


def test_channel_counts_from_events():
    ev = [("MOB", None), ("WEB", "ios"), ("WEB", "desktop"), ("???", None)]
    assert cm.channel_counts_from_events(ev) == {"MOB": 2, "WEB": 1, UNK: 1}


def test_unmapped_codes():
    assert cm.unmapped_codes(["mob", "VRU", None, "tel"]) == ["TEL", "VRU"]
    assert cm.unmapped_codes(["POS", "SWIFT"], kind="txn") == ["SWIFT"]


# def test_vru_is_call():
#     # VRU codes were removed in the 2024 telephony upgrade
#     assert cm.map_event_channel("VRU") == "CALL"


# ------------------------------------------------------------
# moved in from test_channel_mapping_spark.py
EVENTS = [
    ("E1", "MOB", None),
    ("E2", "web", "ios"),
    ("E3", "OLB", "desktop"),
    ("E4", " ivr ", None),
    ("E5", "FAX", None),
]


def test_event_channel_col_matches_python(spark):
    df = spark.createDataFrame(EVENTS, "event_id string, channel_cd string, device_type string")
    rows = df.withColumn("ch", cm.event_channel_col()).orderBy("event_id").collect()
    got = [r["ch"] for r in rows]
    expected = [cm.map_event_channel(c, d) for _, c, d in EVENTS]
    assert got == expected


def test_txn_channel_col(spark):
    df = spark.createDataFrame([("ATM",), ("pos",), ("teller",), ("??",)], "channel_cd string")
    got = [r["ch"] for r in df.select(cm.txn_channel_col().alias("ch")).take(10)]
    assert got == ["ATM", None, "BR", None]


def test_custom_column_names(spark):
    df = spark.createDataFrame([("APP", "android")], "src string, dev string")
    r = df.select(cm.event_channel_col("src", "dev").alias("ch")).first()
    assert r["ch"] == "MOB"
