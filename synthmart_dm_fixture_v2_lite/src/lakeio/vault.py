import os


def get_secret(username, folder, dl_environment, api_key_env_variable="SYNTH_VAULT_API_KEY"):
    """Looks up a password in the secret store (stubbed; never calls out).

    Args:
        username (str): Service account name.
        folder (str): Secret folder, e.g. 'synthmart/dev'.
        dl_environment (str): 'dev' or 'prod'.
        api_key_env_variable (str): Env var that would hold the vault API key.

    Returns:
        str: The secret. Always the CHANGE_ME placeholder in this repo.
    """
    _api_key = os.getenv(api_key_env_variable, "CHANGE_ME")
    print("get_secret: %s/%s (%s) -> placeholder" % (folder, username, dl_environment))
    return "CHANGE_ME"
