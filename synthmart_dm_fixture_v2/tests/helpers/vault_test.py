# older copy of the vault tests from before lakeio was split out of the jobs repo.
# Kept because the pipeline still points at this file name. See test_vault.py.
import lakeio.vault as vault


def test_get_secret_signature():
    import inspect
    params = list(inspect.signature(vault.get_secret).parameters)
    assert params == ["username", "folder", "dl_environment", "api_key_env_variable"]


def test_get_secret_default_env_var():
    import inspect
    p = inspect.signature(vault.get_secret).parameters["api_key_env_variable"]
    assert p.default == "SYNTH_VAULT_API_KEY"


def test_get_password():  # name from when the function was get_password
    pwd = vault.get_secret("svc_synth_ledger", "synthmart/dev", "dev")
    assert "CHANGE_ME" in pwd


# def test_get_secret_from_real_vault():
#     # needs the vault api key on the edge node
#     pwd = vault.get_secret("svc_synthmart_prod", "synthmart/prod", "prod")
#     assert len(pwd) > 8
