import os


def get_datalake_env(return_test_as_dr=False):
    """Returns the data-lake environment name from DL_ENVIRONMENT.

    Args:
        return_test_as_dr (bool): the test cluster is the DR cluster; map 'test' to 'dr'.

    Returns:
        str: 'dev', 'test'/'dr' or 'prod'.
    """
    env = os.getenv("DL_ENVIRONMENT", "dev").strip().lower()
    if env in ("tst", "test", "uat"):
        return "dr" if return_test_as_dr else "test"
    if env in ("prd", "production"):
        return "prod"
    return env or "dev"
