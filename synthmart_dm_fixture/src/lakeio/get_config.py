import os

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

_DEFAULTS = {
    "dev": {
        "data_mart_name": "SYNTH_MART",
        "sql_server_host": "sqlsrv-mart-dev.synthcorp.invalid",
        "sql_server_db": "SynthIQ_Dev",
        "oracle_host": "ora-ledger-dev.synthcorp.invalid",
        "impala_host": "impala-dev.synthcorp.invalid",
        "vault_folder": "synthmart/dev",
        "service_user": "svc_synthmart_dev",
    },
    "prod": {
        "data_mart_name": "SYNTH_MART",
        "sql_server_host": "sqlsrv-mart-prod.synthcorp.invalid",
        "sql_server_db": "SynthIQ",
        "oracle_host": "ora-ledger-prod.synthcorp.invalid",
        "impala_host": "impala-prod.synthcorp.invalid",
        "vault_folder": "synthmart/prod",
        "service_user": "svc_synthmart_prod",
    },
}


def get_config(environment=None, config_dir=None):
    """Returns the environment config dict, reading config/<env>.yaml when present."""
    environment = environment or os.getenv("SQL_ENVIRONMENT", "dev")
    config_dir = config_dir or os.path.join(_REPO_ROOT, "config")
    cfg = dict(_DEFAULTS.get(environment, _DEFAULTS["dev"]))
    path = os.path.join(config_dir, "%s.yaml" % environment)
    if yaml is not None and os.path.exists(path):
        with open(path) as fh:
            cfg.update(yaml.safe_load(fh) or {})
    cfg["environment"] = environment
    return cfg
