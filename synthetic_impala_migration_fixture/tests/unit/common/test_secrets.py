import pytest

from synthmart.common import secrets


def test_get_secret_defaults_to_placeholder(monkeypatch):
    monkeypatch.delenv("SYNTH_UNIT_TEST_SECRET", raising=False)
    assert secrets.get_secret("SYNTH_UNIT_TEST_SECRET") == "CHANGE_ME"
    assert secrets.get_secret("SYNTH_UNIT_TEST_SECRET", "other") == "other"


@pytest.mark.parametrize("value,expected", [
    (None, True), ("", True), ("CHANGE_ME", True), ("CHANGE_ME_LATER", True), ("s3cr3t-from-vault", False),
])
def test_is_placeholder(value, expected):
    assert secrets.is_placeholder(value) is expected


def test_require_secret(monkeypatch):
    monkeypatch.delenv("SYNTH_UNIT_TEST_SECRET", raising=False)
    with pytest.raises(RuntimeError):
        secrets.require_secret("SYNTH_UNIT_TEST_SECRET")
    monkeypatch.setenv("SYNTH_UNIT_TEST_SECRET", "configured-in-test")
    assert secrets.require_secret("SYNTH_UNIT_TEST_SECRET") == "configured-in-test"
