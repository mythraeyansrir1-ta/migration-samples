"""Tests for store_analytics.common.udfs (pure functions + Spark SQL registration)."""
import hashlib
import os
import zipfile
from collections import Counter

import pytest

from store_analytics.common import udfs

CHROME_DESKTOP = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/119.0.0.0 Safari/537.36")
SAFARI_IPHONE = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) "
                 "Version/17.1 Mobile/15E148 Safari/604.1")
SAFARI_IPAD = ("Mozilla/5.0 (iPad; CPU OS 16_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) "
               "Version/16.6 Mobile/15E148 Safari/604.1")
ANDROID_PHONE = ("Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) "
                 "Chrome/118.0.0.0 Mobile Safari/537.36")
ANDROID_TABLET = ("Mozilla/5.0 (Linux; Android 12; SM-X200) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/117.0.0.0 Safari/537.36")
EDGE = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 "
        "Safari/537.36 Edg/119.0.2151.58")
FIREFOX = "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:120.0) Gecko/20100101 Firefox/120.0"
SAMSUNG = ("Mozilla/5.0 (Linux; Android 13; SM-S911B) AppleWebKit/537.36 (KHTML, like Gecko) "
           "SamsungBrowser/23.0 Chrome/115.0.0.0 Mobile Safari/537.36")
IE11 = "Mozilla/5.0 (Windows NT 6.1; WOW64; Trident/7.0; rv:11.0) like Gecko"
APP_IOS = "SynthMartApp/5.2.1 (iOS 17.1; iPhone14,2) CFNetwork/1474"
GOOGLEBOT = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
CURL = "curl/8.4.0"
MONITOR = "synthmart-monitor/1.4 (uptime probe)"


@pytest.mark.parametrize("raw, expected", [
    ("(555) 555-0123", "+15555550123"),
    ("555.555.0123", "+15555550123"),
    ("1-800-555-0199", "+18005550199"),
    ("+1 416 555 0199", "+14165550199"),
    ("555-555-0123 x42", "+15555550123"),
    ("555 555 0123 ext. 7", "+15555550123"),
    ("+44 20 7946 0958", "+442079460958"),
    ("0044 20 7946 0958", "+442079460958"),
    ("555-0123", None),
    ("055-555-0123", None),        # area code cannot start with 0
    ("555-155-0123", None),        # exchange cannot start with 1
    ("2222222222", None),
    ("", None),
    ("   ", None),
    (None, None),
    ("not a phone", None),
])
def test_normalize_phone(raw, expected):
    assert udfs.normalize_phone(raw) == expected


def test_hash_pii_normalises_and_salts():
    expected = hashlib.sha256(b"ava.testerson@example.com").hexdigest()
    assert udfs.hash_pii("  Ava.Testerson@Example.com ") == expected
    salted = udfs.hash_pii("ava.testerson@example.com", salt="pepper")
    assert salted == hashlib.sha256(b"pepperava.testerson@example.com").hexdigest()
    assert salted != expected
    assert len(salted) == 64


@pytest.mark.parametrize("value", [None, "", "   "])
def test_hash_pii_blank_is_none(value):
    assert udfs.hash_pii(value) is None


@pytest.mark.parametrize("email, domain", [
    ("noah.sampleton@Example.com", "example.com"),
    ("ops@synthmart.example", "synthmart.example"),
    ("weird@sub.example.co.", "sub.example.co"),
    ("a@b@example.com", "example.com"),
    ("no-at-sign.example.com", None),
    ("@example.com", None),
    ("user@localhost", None),
    ("user@exa mple.com", None),
    (None, None),
])
def test_email_domain(email, domain):
    assert udfs.email_domain(email) == domain


@pytest.mark.parametrize("url, page_type", [
    ("https://www.synthmart.example/", "HOME"),
    ("/", "HOME"),
    ("https://www.synthmart.example/?q=oat+milk", "SEARCH"),
    ("/search?q=tent", "SEARCH"),
    ("/s/garden-hose", "SEARCH"),
    ("/c/fresh-produce", "CATEGORY"),
    ("/category/electronics/audio", "CATEGORY"),
    ("/p/SKU0000101", "PRODUCT"),
    ("/product/bluetooth-speaker-sku0004012", "PRODUCT"),
    ("/brand-x/SKU0000123", "PRODUCT"),
    ("/cart", "CART"),
    ("/basket/", "CART"),
    ("/checkout/shipping", "CHECKOUT"),
    ("/checkout/confirmation?order=W0000012345", "CONFIRMATION"),
    ("/order-confirmation", "CONFIRMATION"),
    ("/account/orders", "ACCOUNT"),
    ("/login?next=/cart", "ACCOUNT"),
    ("www.synthmart.example/cart", "CART"),
    ("cart?x=1", "CART"),
    ("/stores/locator", "OTHER"),
    (None, None),
])
def test_classify_page_type(url, page_type):
    assert udfs.classify_page_type(url) == page_type


@pytest.mark.parametrize("ua, device, browser, bot", [
    (CHROME_DESKTOP, "desktop", "Chrome", False),
    (SAFARI_IPHONE, "mobile", "Safari", False),
    (SAFARI_IPAD, "tablet", "Safari", False),
    (ANDROID_PHONE, "mobile", "Chrome", False),
    (ANDROID_TABLET, "tablet", "Chrome", False),
    (EDGE, "desktop", "Edge", False),
    (FIREFOX, "desktop", "Firefox", False),
    (SAMSUNG, "mobile", "Samsung Internet", False),
    (IE11, "desktop", "Internet Explorer", False),
    (APP_IOS, "mobile", "SynthMart App", False),
    (GOOGLEBOT, "bot", "Bot", True),
    (CURL, "bot", "Bot", True),
    (MONITOR, "bot", "Bot", True),
    ("SomethingUnheardOf/1.0", "desktop", "Other", False),
])
def test_user_agent_classification(ua, device, browser, bot):
    assert udfs.device_type_from_user_agent(ua) == device
    assert udfs.browser_from_user_agent(ua) == browser
    assert udfs.is_bot_user_agent(ua) is bot
    assert udfs.parse_user_agent(ua) == (device, browser, bot)


def test_user_agent_missing():
    assert udfs.device_type_from_user_agent(None) is None
    assert udfs.browser_from_user_agent("") is None
    assert udfs.is_bot_user_agent(None) is False


@pytest.mark.parametrize("birth_year, as_of, band", [
    (2006, 2024, "18-24"),
    (2000, 2024, "18-24"),
    (1999, 2024, "25-34"),
    (1990, 2024, "25-34"),
    (1985, 2024, "35-44"),
    (1975, 2024, "45-54"),
    (1960, 2024, "55-64"),
    (1959, 2024, "65+"),
    (1914, 2024, "65+"),
    (1913, 2024, "UNKNOWN"),
    (2007, 2024, "UNKNOWN"),
    (None, 2024, "UNKNOWN"),
    ("19x0", 2024, "UNKNOWN"),
    ("1980", "2024", "35-44"),
])
def test_age_band(birth_year, as_of, band):
    assert udfs.age_band(birth_year, as_of) == band


@pytest.mark.parametrize("url, domain", [
    ("https://www.google.example/search?q=tents", "google.example"),
    ("http://m.social.example/feed", "m.social.example"),
    ("https://user:pw@shop.example:8443/x", "shop.example"),
    ("newsletter.synthmart.example/jan", "newsletter.synthmart.example"),
    ("android-app://com.mail.example", "com.mail.example"),
    ("localhost:8080", None),
    ("", None),
    (None, None),
])
def test_referrer_domain(url, domain):
    assert udfs.referrer_domain(url) == domain


def test_bucket_for_key_is_deterministic_and_in_range():
    assert udfs.bucket_for_key("L000000001", 10) == udfs.bucket_for_key("L000000001", 10)
    expected = int(hashlib.md5(b"L000000001").hexdigest()[:8], 16) % 64
    assert udfs.bucket_for_key("L000000001", 64) == expected
    assert udfs.bucket_for_key(None, 8) == 0
    assert udfs.bucket_for_key(12345, 1) == 0
    counts = Counter(udfs.bucket_for_key("L%09d" % i, 4) for i in range(4000))
    assert set(counts) == {0, 1, 2, 3}
    assert min(counts.values()) > 800


def test_bucket_for_key_rejects_bad_bucket_count():
    with pytest.raises(ValueError):
        udfs.bucket_for_key("x", 0)


def test_registry_names_and_types():
    assert list(udfs.UDF_REGISTRY) == [
        "sa_normalize_phone", "sa_hash_pii", "sa_email_domain", "sa_page_type", "sa_device_type",
        "sa_browser", "sa_is_bot", "sa_age_band", "sa_referrer_domain",
    ]
    assert udfs.UDF_REGISTRY["sa_is_bot"] == (udfs.is_bot_user_agent, "boolean")
    assert all(rtype in ("string", "boolean") for _, rtype in udfs.UDF_REGISTRY.values())


def test_get_udf_unknown_name():
    with pytest.raises(KeyError):
        udfs.get_udf("sa_does_not_exist")


def test_register_udfs_with_stub_session():
    registered = []

    class StubRegistration(object):
        def register(self, name, func, return_type):
            registered.append((name, func, return_type))

    class StubSpark(object):
        udf = StubRegistration()

    names = udfs.register_udfs(StubSpark(), names=["sa_page_type", "sa_is_bot"])
    assert names == ["sa_page_type", "sa_is_bot"]
    assert registered[1] == ("sa_is_bot", udfs.is_bot_user_agent, "boolean")
    with pytest.raises(KeyError):
        udfs.register_udfs(StubSpark(), names=["nope"])


_SHIPPED = {}


@pytest.fixture
def udf_session(spark, monkeypatch, tmp_path_factory):
    """Prepare the local session for Python UDFs the way spark_submit_wrapper.sh does on the cluster.

    * the package is shipped to the Python workers as a zip (``--py-files store_analytics.zip``),
    * the suite-wide ARROW_PRE_0_15_IPC_FORMAT=1 (Spark 2.4 compatibility) is refused by PySpark 3+.
    """
    monkeypatch.delenv("ARROW_PRE_0_15_IPC_FORMAT", raising=False)
    udfs._UDF_CACHE.clear()
    if "zip" not in _SHIPPED:
        package_dir = os.path.dirname(os.path.dirname(os.path.abspath(udfs.__file__)))
        target = str(tmp_path_factory.mktemp("pyfiles") / "store_analytics.zip")
        with zipfile.ZipFile(target, "w") as archive:
            for root, _, files in os.walk(package_dir):
                for name in files:
                    if name.endswith(".py"):
                        path = os.path.join(root, name)
                        archive.write(path, os.path.relpath(path, os.path.dirname(package_dir)))
        spark.sparkContext.addPyFile(target)
        _SHIPPED["zip"] = target
    return spark


@pytest.mark.spark
def test_udfs_in_spark_sql(udf_session):
    spark = udf_session
    names = udfs.register_udfs(spark)
    assert len(names) == 9
    row = spark.sql(
        "SELECT sa_email_domain('ava@Example.com') AS domain, "
        "sa_page_type('/p/SKU0000101') AS page_type, "
        "sa_is_bot('curl/8.4.0') AS is_bot, "
        "sa_age_band(1990, 2024) AS age_band, "
        "sa_normalize_phone('(555) 555-0123') AS phone, "
        "sa_hash_pii('x', 's') AS salted"
    ).collect()[0]
    assert row["domain"] == "example.com"
    assert row["page_type"] == "PRODUCT"
    assert row["is_bot"] is True
    assert row["age_band"] == "25-34"
    assert row["phone"] == "+15555550123"
    assert row["salted"] == hashlib.sha256(b"sx").hexdigest()


@pytest.mark.spark
def test_get_udf_on_dataframe(udf_session):
    spark = udf_session
    df = spark.createDataFrame([(SAFARI_IPAD,), (GOOGLEBOT,), (None,)], "user_agent STRING")
    out = df.select(udfs.get_udf("sa_device_type")("user_agent").alias("device_type")).collect()
    assert [r["device_type"] for r in out] == ["tablet", "bot", None]
