# sloppy tests, kept here because that's where the module is. pure python, no spark needed
from synthmart.channel_model_consumer.channel_mapping import *
from synthmart.channel_model_consumer.legacy_rules import legacy_pref


def test_event_codes():
    assert map_event_channel("app") == "MOB"
    assert map_event_channel(" OLB ") == "WEB"
    assert map_event_channel("IVR") == "CALL"
    assert map_event_channel(None) == "UNK"
    assert map_event_channel("SOMETHING_NEW") == "UNK"


def test_phone_browser_is_mobile():
    assert map_event_channel("WEB", "android") == "MOB"
    assert map_event_channel("WEB", "desktop") == "WEB"


def test_txn_codes():
    assert map_txn_channel("teller") == "BR"
    assert map_txn_channel("POS") is None
    assert map_txn_channel(None) is None


def test_top_two():
    assert top_two({"MOB": 5, "WEB": 3, "ATM": 0}) == ("MOB", "WEB")
    assert top_two({}) == ("UNK", None)
    # tie -> CHANNELS order
    assert top_two({"WEB": 2, "MOB": 2})[0] == "MOB"


def test_legacy():
    assert legacy_pref(10, 1, 0, 0, 0) == "MOB"
    assert legacy_pref(0, 0, 0, 0, 0, age_yrs=70) == "BR"
    assert legacy_pref(1, 0, 4, 1, 0) == "ATM"


def test_unmapped():
    assert unmapped_codes(["app", "XYZ", None]) == ["XYZ"]
    assert channel_counts_from_events([("APP", None), ("WEB", "ios")]) == {"MOB": 2}
