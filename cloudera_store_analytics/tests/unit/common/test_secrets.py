"""Tests for store_analytics.common.secrets (alias resolution, masking, redaction)."""
import logging
from collections import OrderedDict

import pytest

from store_analytics.common import secrets
from store_analytics.common.secrets import (
    CREDENTIAL_PROVIDER_KEY,
    PLACEHOLDER,
    env_var_name,
    get_password,
    is_placeholder,
    is_sensitive_key,
    mask,
    meets_password_policy,
    redact_dict,
    redact_text,
)

FAKE_PASSWORD = "not-a-real-password"

JDBC_FIXTURE = {
    "url": "jdbc:postgresql://reporting-db.synthmart.example:5432/reporting",
    "user": "svc_report_writer",
    "password": FAKE_PASSWORD,
    "password_alias": "reporting.db.password",
    "token": "CHANGE_ME",
    "token_alias": "dashboard.api.token",
    "credential_provider_path": "jceks://hdfs/apps/synthmart/secrets/synthmart.jceks",
}


class FakeHadoopConf(object):
    """Stand-in for org.apache.hadoop.conf.Configuration behind spark._jsc."""

    def __init__(self, passwords=None, provider=None, error=None):
        self.values = {}
        if provider:
            self.values[CREDENTIAL_PROVIDER_KEY] = provider
        self.passwords = passwords or {}
        self.error = error
        self.lookups = []

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value):
        self.values[key] = value

    def getPassword(self, alias):  # noqa: N802 - Java method name
        self.lookups.append(alias)
        if self.error:
            raise self.error
        value = self.passwords.get(alias)
        return None if value is None else list(value)  # py4j hands char[] over as a sequence


class FakeJsc(object):
    def __init__(self, conf):
        self._conf = conf

    def hadoopConfiguration(self):  # noqa: N802
        return self._conf


class FakeSpark(object):
    def __init__(self, conf):
        self._jsc = FakeJsc(conf)


@pytest.fixture(autouse=True)
def clean_secret_state(monkeypatch):
    secrets.clear_cache()
    for name in ("SA_SECRET_CRM_DB_PASSWORD", "SA_SECRET_ERP_DB_PASSWORD", "SA_SECRET_PAGERDUTY_ROUTING_KEY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(secrets, "_active_spark_context", lambda: None)
    yield
    secrets.clear_cache()


@pytest.mark.parametrize("alias, expected", [
    ("crm.db.password", "SA_SECRET_CRM_DB_PASSWORD"),
    ("pagerduty.routing.key", "SA_SECRET_PAGERDUTY_ROUTING_KEY"),
    ("tableau.pat.secret", "SA_SECRET_TABLEAU_PAT_SECRET"),
    (" erp-db..password ", "SA_SECRET_ERP_DB_PASSWORD"),
])
def test_env_var_name(alias, expected):
    assert env_var_name(alias) == expected


def test_env_var_name_rejects_empty_alias():
    with pytest.raises(ValueError):
        env_var_name("  ")


def test_environment_variable_wins(monkeypatch):
    monkeypatch.setenv("SA_SECRET_CRM_DB_PASSWORD", FAKE_PASSWORD)
    conf = FakeHadoopConf(passwords={"crm.db.password": "ignored-provider-value"})
    assert get_password("crm.db.password", spark=FakeSpark(conf)) == FAKE_PASSWORD
    assert conf.lookups == []


def test_placeholder_env_value_logs_warning(monkeypatch, caplog):
    monkeypatch.setenv("SA_SECRET_ERP_DB_PASSWORD", "CHANGE_ME")
    with caplog.at_level(logging.WARNING, logger="store_analytics.common.secrets"):
        assert get_password("erp.db.password") == "CHANGE_ME"
    assert "placeholder" in caplog.text
    assert "SA_SECRET_ERP_DB_PASSWORD" in caplog.text


def test_credential_provider_lookup_sets_provider_path():
    conf = FakeHadoopConf(passwords={"erp.db.password": FAKE_PASSWORD})
    config = {"jdbc": {"credential_provider_path": "jceks://hdfs/apps/synthmart/secrets/synthmart.jceks"}}
    assert get_password("erp.db.password", config=config, spark=FakeSpark(conf)) == FAKE_PASSWORD
    assert conf.values[CREDENTIAL_PROVIDER_KEY].startswith("jceks://hdfs/apps/synthmart")


def test_existing_provider_path_is_not_overridden():
    conf = FakeHadoopConf(passwords={"erp.db.password": FAKE_PASSWORD}, provider="jceks://hdfs/tmp/other.jceks")
    config = {"jdbc": {"credential_provider_path": "jceks://hdfs/apps/synthmart/secrets/synthmart.jceks"}}
    get_password("erp.db.password", config=config, spark=FakeSpark(conf))
    assert conf.values[CREDENTIAL_PROVIDER_KEY] == "jceks://hdfs/tmp/other.jceks"


def test_provider_results_are_cached_until_cleared():
    conf = FakeHadoopConf(passwords={"crm.db.password": FAKE_PASSWORD})
    spark = FakeSpark(conf)
    assert get_password("crm.db.password", spark=spark) == FAKE_PASSWORD
    assert get_password("crm.db.password", spark=spark) == FAKE_PASSWORD
    assert conf.lookups == ["crm.db.password"]
    secrets.clear_cache()
    get_password("crm.db.password", spark=spark)
    assert conf.lookups == ["crm.db.password", "crm.db.password"]


def test_missing_alias_falls_back_to_placeholder(caplog):
    conf = FakeHadoopConf(passwords={})
    with caplog.at_level(logging.WARNING, logger="store_analytics.common.secrets"):
        assert get_password("finance.db.password", spark=FakeSpark(conf)) == PLACEHOLDER
    assert "finance.db.password" in caplog.text


def test_provider_failure_is_logged_without_value(caplog):
    conf = FakeHadoopConf(error=RuntimeError("keystore %s unreadable" % FAKE_PASSWORD))
    with caplog.at_level(logging.WARNING, logger="store_analytics.common.secrets"):
        assert get_password("crm.db.password", spark=FakeSpark(conf)) == PLACEHOLDER
    assert "RuntimeError" in caplog.text
    assert FAKE_PASSWORD not in caplog.text


def test_no_spark_context_uses_placeholder():
    assert get_password("pagerduty.routing.key") == PLACEHOLDER


def test_active_context_is_used_when_spark_not_passed(monkeypatch):
    conf = FakeHadoopConf(passwords={"pagerduty.routing.key": "fake-routing-key"})
    monkeypatch.setattr(secrets, "_active_spark_context", lambda: FakeSpark(conf))
    assert get_password("pagerduty.routing.key") == "fake-routing-key"


def test_password_policy():
    assert secrets.password_policy_min_length == 12
    assert meets_password_policy("Abcdefgh1234")
    assert not meets_password_policy("short1A")
    assert not meets_password_policy("alllowercaseletters")
    assert meets_password_policy("alllowercase-letters")
    assert not meets_password_policy("")
    assert meets_password_policy("abcd1234", min_length=8)


@pytest.mark.parametrize("value, expected", [
    ("CHANGE_ME", True),
    ("change_me_smtp", True),
    ("", True),
    (None, True),
    (FAKE_PASSWORD, False),
])
def test_is_placeholder(value, expected):
    assert is_placeholder(value) is expected


def test_mask_hides_length_and_content():
    assert mask(FAKE_PASSWORD) == "********"
    assert mask("x") == "********"
    assert mask("") == ""
    assert mask(None) is None
    assert mask("tok-123456789abc", visible=4) == "********9abc"
    assert mask("abc", visible=4) == "********"


@pytest.mark.parametrize("key, expected", [
    ("password", True),
    ("db_passwd", True),
    ("token", True),
    ("api_key", True),
    ("pagerduty_routing_key", True),
    ("password_alias", False),
    ("token_name", False),
    ("credential_provider_path", False),
    ("password_policy_min_length", False),
    ("user", False),
    (None, False),
])
def test_is_sensitive_key(key, expected):
    assert is_sensitive_key(key) is expected


def test_redact_text_masks_inline_password():
    url = "jdbc:sqlserver://erp-db.synthmart.example:1433;databaseName=ERP_PROD;password=%s;" % FAKE_PASSWORD
    redacted = redact_text(url)
    assert FAKE_PASSWORD not in redacted
    assert "password=********" in redacted
    assert redact_text(None) is None


def test_redact_dict_masks_values_but_keeps_aliases():
    redacted = redact_dict(JDBC_FIXTURE)
    assert redacted["password"] == "********"
    assert redacted["token"] == "********"
    assert redacted["password_alias"] == "reporting.db.password"
    assert redacted["token_alias"] == "dashboard.api.token"
    assert redacted["user"] == "svc_report_writer"
    assert redacted["credential_provider_path"] == JDBC_FIXTURE["credential_provider_path"]
    assert JDBC_FIXTURE["password"] == FAKE_PASSWORD  # input untouched


def test_redact_dict_recurses_into_nested_structures():
    payload = OrderedDict([
        ("sources", {"crm": {"password": FAKE_PASSWORD, "url": "jdbc:oracle:thin:@//crm-db.synthmart.example:1521/CRMPRD"}}),
        ("hooks", [{"token": "CHANGE_ME"}, "password=%s" % FAKE_PASSWORD]),
        ("retries", 3),
    ])
    redacted = redact_dict(payload)
    assert isinstance(redacted, OrderedDict)
    assert redacted["sources"]["crm"]["password"] == "********"
    assert redacted["hooks"][0]["token"] == "********"
    assert redacted["hooks"][1] == "password=********"
    assert redacted["retries"] == 3
