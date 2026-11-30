from lakeio.vault import get_secret


def test_returns_placeholder():
    assert get_secret("svc_synthmart_dev", "synthmart/dev", "dev") == "CHANGE_ME"


def test_placeholder_even_with_api_key(monkeypatch):
    monkeypatch.setenv("SYNTH_VAULT_API_KEY", "CHANGE_ME_FAKE_KEY")
    assert get_secret("svc", "f", "prod").startswith("CHANGE_ME")


def test_custom_env_variable(monkeypatch):
    monkeypatch.setenv("OTHER_KEY_VAR", "CHANGE_ME_OTHER")
    assert get_secret("svc", "f", "dev", api_key_env_variable="OTHER_KEY_VAR") == "CHANGE_ME"


def test_prints_folder_not_secret(capsys):
    get_secret("svc_x", "synthmart/prod", "prod")
    out = capsys.readouterr().out
    assert "synthmart/prod/svc_x" in out
    assert "placeholder" in out
