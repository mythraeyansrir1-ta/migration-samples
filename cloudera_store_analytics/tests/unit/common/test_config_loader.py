"""Tests for store_analytics.common.config_loader."""
import os
import textwrap

import pytest
import yaml

from store_analytics.common import config_loader as cl
from store_analytics.common.exceptions import ConfigError

BLUEPRINT_KEYS = (
    "project.name", "project.code", "project.owner_team", "project.support_email",
    "paths.local_staging_dir", "paths.local_model_cache",
    "hdfs.nameservice", "hdfs.landing_root", "hdfs.raw_root", "hdfs.archive_root", "hdfs.reject_root",
    "hdfs.control_root", "hdfs.warehouse_root", "hdfs.audit_root", "hdfs.model_root", "hdfs.export_root",
    "hdfs.checkpoint_root", "hdfs.tmp_root", "hdfs.app_root", "hdfs.hive_warehouse_root", "hdfs.hdfs_bin",
    "hive.jdbc_url", "hive.beeline_bin", "hive.hive_bin", "hive.databases.raw", "hive.databases.stage",
    "hive.databases.core", "hive.databases.features", "hive.databases.mart", "hive.databases.audit",
    "hive.dynamic_partition_mode", "hive.max_dynamic_partitions", "hive.udf_jar",
    "impala.host", "impala.port", "impala.impala_shell_bin", "impala.use_kerberos", "impala.use_ssl",
    "impala.refresh_after_write", "impala.request_pool",
    "spark.app_name_prefix", "spark.master", "spark.deploy_mode", "spark.default_profile", "spark.yarn_queue",
    "spark.enable_hive_support", "spark.shuffle_partitions", "spark.broadcast_threshold_mb",
    "spark.partition_overwrite_mode", "spark.extra_conf",
    "kerberos.enabled", "kerberos.principal", "kerberos.keytab", "kerberos.realm",
    "jdbc.credential_provider_path", "jdbc.sources.crm.url", "jdbc.sources.erp.driver",
    "jdbc.sources.finance.password_alias", "jdbc.sources.reporting.batchsize",
    "audit.enabled", "audit.table", "audit.fail_job_on_audit_error",
    "alerting.enabled", "alerting.smtp_host", "alerting.smtp_port", "alerting.from_addr",
    "alerting.default_recipients", "alerting.critical_recipients", "alerting.pagerduty_url",
    "alerting.pagerduty_routing_key_alias", "alerting.webhook_url", "alerting.throttle_minutes",
    "metrics.enabled", "metrics.graphite_host", "metrics.graphite_port", "metrics.prefix",
    "yarn.rm_url", "yarn.verify_ssl", "yarn.ca_bundle", "yarn.allow_insecure_fallback",
    "dashboard.api_url", "dashboard.token_alias",
    "tableau.server_url", "tableau.api_version", "tableau.site", "tableau.token_name", "tableau.token_alias",
    "business.base_currency", "business.fiscal_year_start_month", "business.fiscal_calendar_pattern",
    "business.week_start_day", "business.comparable_store_min_periods", "business.churn_inactivity_days",
    "business.rfm_lookback_days", "business.late_arrival_window_days", "business.session_timeout_minutes",
    "business.basket_min_size", "business.basket_max_size", "business.return_match_lookback_days",
    "business.tax_rates.default", "business.tax_rates.CA", "business.tax_rates.RX",
    "business.kpi_targets.net_sales_growth_pct", "business.kpi_targets.return_rate_pct",
    "retention.landing_days", "retention.archive_days", "retention.raw_days", "retention.stage_days",
    "retention.core_days", "retention.audit_days", "retention.tmp_days",
    "dq.enabled", "dq.fail_on_critical", "dq.sample_failures",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in list(os.environ):
        if name.startswith("SA_CONF__"):
            monkeypatch.delenv(name, raising=False)


def _write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(text))
    return path


@pytest.fixture
def mini_config(tmp_path):
    """Small self-contained config directory to exercise the merge order."""
    root = tmp_path / "config"
    _write(root / "base.yaml", """
        project: {name: demo}
        paths: {local_staging_dir: /var/tmp/demo}
        hdfs: {nameservice: "hdfs://ns1"}
        hive:
          databases: {raw: r, stage: s, core: c, features: f, mart: m, audit: a}
        spark:
          shuffle_partitions: 10
          enable_hive_support: true
          extra_conf:
            spark.serializer: org.apache.spark.serializer.KryoSerializer
        audit:
          enabled: true
          spool_dir: "${paths.local_staging_dir}/spool"
        alerting:
          enabled: true
          recipients: [a@example.com]
          subject_prefix: "[demo ${env}]"
        feeds: {placeholder: true}
        layer: base
    """)
    _write(root / "feeds.yaml", """
        feeds:
          pos_transactions: {feed_code: POS_TXN, min_expected_records: 10}
        jdbc_extracts:
          store_master: {source: erp}
    """)
    _write(root / "spark" / "job_profiles.yaml", """
        spark_profiles:
          profiles:
            small: {spark.executor.instances: 2}
          job_overrides: {build_dim_store: small}
    """)
    _write(root / "environments" / "dev.yaml", """
        spark: {shuffle_partitions: 20}
        layer: env
        alerting: {enabled: false}
    """)
    return root


# ---------------------------------------------------------------------------------------------
# repository configuration
# ---------------------------------------------------------------------------------------------
@pytest.mark.parametrize("env, partitions, alerting, metrics", [
    ("dev", 50, False, False),
    ("qa", 200, True, True),
    ("prod", 2000, True, True),
])
def test_repo_config_loads_for_every_environment(config_dir, env, partitions, alerting, metrics):
    config = cl.load_config(env, config_dir=str(config_dir))
    assert config.env == env
    assert config.get("env") == env
    assert config.get("spark.shuffle_partitions") == partitions
    assert config.get_bool("alerting.enabled") is alerting
    assert config.get_bool("metrics.enabled") is metrics
    assert config.get("hive.databases.core") == "synth_core"
    assert str(config_dir / "base.yaml") in config.sources


def test_base_yaml_contains_every_blueprint_key(config_dir):
    base = cl.JobConfig(cl.load_yaml(str(config_dir / "base.yaml")), "prod")
    missing = [key for key in BLUEPRINT_KEYS if key not in base]
    assert missing == []
    assert base.get("paths.sql_root", "unset") is None


def test_environment_hosts_are_overridden(config_dir):
    dev = cl.load_config("dev", config_dir=str(config_dir))
    prod = cl.load_config("prod", config_dir=str(config_dir))
    assert "-dev." in dev.get("hive.jdbc_url")
    assert dev.get("impala.host") == "impalad-dev.cdh.synthmart.example"
    assert dev.get("jdbc.sources.crm.url").startswith("jdbc:oracle:thin:@//crm-db-dev.synthmart.example")
    assert dev.get("jdbc.sources.crm.driver") == "oracle.jdbc.OracleDriver"   # inherited from base
    assert prod.get("impala.host") == "impalad-lb.cdh.synthmart.example"
    assert dev.get("kerberos.principal") != prod.get("kerberos.principal")


def test_prod_jdbc_sources_use_credential_aliases_only(config_dir):
    prod = cl.load_config("prod", config_dir=str(config_dir))
    assert prod.get("jdbc.sources.crm.password_alias") == "crm.db.password"
    for name, source in prod.get("jdbc.sources").items():
        assert "password" not in source, name
        assert source["password_alias"].endswith(".password")


def test_interpolated_values_in_repo_config(config_dir):
    dev = cl.load_config("dev", config_dir=str(config_dir))
    assert dev.get("audit.spool_dir") == "/var/tmp/synthmart/audit_spool"
    assert dev.get("alerting.subject_prefix") == "[store-analytics dev]"


def test_spark_profiles_come_from_domain_file_and_env_overrides(config_dir):
    prod = cl.load_config("prod", config_dir=str(config_dir))
    dev = cl.load_config("dev", config_dir=str(config_dir))
    assert prod.get("spark_profiles.job_overrides.build_fact_sales") == "large"
    assert prod.get("spark_profiles.profiles.heavy.spark.yarn.queue") == "root.synthmart.heavy"
    assert prod.get("spark_profiles.profiles.medium.spark.sql.shuffle.partitions") == 800
    assert dev.get("spark_profiles.profiles.medium.spark.sql.shuffle.partitions") == 50
    assert dev.get("spark_profiles.profiles.medium.spark.executor.memory") == "8g"     # untouched by dev
    assert dev.get("spark_profiles.profiles.heavy.spark.yarn.queue") == "root.synthmart.dev"


@pytest.mark.parametrize("job_name", [
    "ingest_pos_transactions", "extract_crm_customer_full", "register_raw_partitions", "stage_returns",
    "build_web_sessions", "build_price_promo_bridge", "feat_basket_affinity", "score_churn",
    "eval_champion_challenger", "publish_scores", "mart_customer_360", "train_store_clustering",
    "dq_checks", "dq_sla", "report_jdbc_publish", "maint_compaction",
])
def test_job_overrides_cover_step_registry_job_names(config_dir, job_name):
    config = cl.load_config("prod", config_dir=str(config_dir))
    profile = config.get("spark_profiles.job_overrides.%s" % job_name)
    assert profile in config.get("spark_profiles.profiles")


# ---------------------------------------------------------------------------------------------
# merge order
# ---------------------------------------------------------------------------------------------
def test_merge_order_base_domain_env_overrides_environment(mini_config, monkeypatch):
    monkeypatch.setenv("SA_CONF__spark__shuffle_partitions", "40")
    config = cl.load_config("dev", config_dir=str(mini_config), overrides={"spark.shuffle_partitions": 30,
                                                                             "layer": "override"})
    assert config.get("spark.shuffle_partitions") == 40          # env var beats everything
    assert config.get("layer") == "override"                     # overrides beat env file
    assert config.get("alerting.enabled") is False                # env file beats base
    assert config.get("alerting.recipients") == ["a@example.com"]  # base survives a partial override
    assert config.get("feeds.pos_transactions.feed_code") == "POS_TXN"
    assert config.get("feeds.placeholder") is True                 # dicts merge, domain does not replace
    assert config.get("jdbc_extracts.store_master.source") == "erp"
    assert config.get("spark_profiles.job_overrides.build_dim_store") == "small"
    assert config.sources[-1] == "<environment>"


def test_missing_environment_file_only_warns(mini_config, caplog):
    config = cl.load_config("qa", config_dir=str(mini_config))
    assert config.get("spark.shuffle_partitions") == 10
    assert any("No environment file" in record.getMessage() for record in caplog.records)


def test_domain_file_without_merge_key_is_wrapped(mini_config):
    _write(mini_config / "models.yaml", """
        churn_gbt: {champion_version: 4.2.0}
    """)
    config = cl.load_config("dev", config_dir=str(mini_config))
    assert config.get("models.churn_gbt.champion_version") == "4.2.0"


def test_dotted_and_nested_overrides(mini_config):
    config = cl.load_config("dev", config_dir=str(mini_config), overrides={
        "audit.enabled": False,
        "alerting": {"throttle_minutes": 5},
        "spark.extra_conf.spark.sql.shuffle.partitions": "8",
        "brand_new.section.key": 1,
    })
    assert config.get("audit.enabled") is False
    assert config.get("alerting.throttle_minutes") == 5
    assert config.get("alerting.recipients") == ["a@example.com"]
    assert config.get("spark.extra_conf")["spark.sql.shuffle.partitions"] == "8"
    assert config.get("spark.extra_conf.spark.serializer").endswith("KryoSerializer")
    assert config.get("brand_new.section.key") == 1


def test_environment_variable_overrides_are_coerced(mini_config, monkeypatch):
    monkeypatch.setenv("SA_CONF__ALERTING__ENABLED", "yes")
    monkeypatch.setenv("SA_CONF__alerting__recipients", "x@example.com, y@example.com")
    monkeypatch.setenv("SA_CONF__audit__retries", "3")
    monkeypatch.setenv("SA_CONF__audit__ratio", "0.25")
    monkeypatch.setenv("SA_CONF__audit__mode", "0750")
    config = cl.load_config("dev", config_dir=str(mini_config))
    assert config.get("alerting.enabled") is True
    assert config.get("alerting.recipients") == ["x@example.com", "y@example.com"]
    assert config.get("audit.retries") == 3
    assert config.get("audit.ratio") == 0.25
    assert config.get("audit.mode") == "0750"


def test_environment_variable_with_wrong_type_is_rejected(mini_config, monkeypatch):
    monkeypatch.setenv("SA_CONF__spark__shuffle_partitions", "many")
    with pytest.raises(ConfigError):
        cl.load_config("dev", config_dir=str(mini_config))


def test_interpolation_resolves_known_references_only(mini_config):
    _write(mini_config / "environments" / "dev.yaml", """
        sql: {template: "${hivevar:run_date} in ${hdfs.nameservice}"}
    """)
    config = cl.load_config("dev", config_dir=str(mini_config))
    assert config.get("audit.spool_dir") == "/var/tmp/demo/spool"
    assert config.get("alerting.subject_prefix") == "[demo dev]"
    assert config.get("sql.template") == "${hivevar:run_date} in hdfs://ns1"


def test_validation_reports_missing_sections(tmp_path):
    root = tmp_path / "broken"
    _write(root / "base.yaml", """
        project: {name: x}
        hdfs: {}
        hive: {databases: {raw: r}}
        spark: {shuffle_partitions: 0}
    """)
    with pytest.raises(ConfigError) as excinfo:
        cl.load_config("dev", config_dir=str(root))
    assert "hive.databases lacks layers" in str(excinfo.value)
    assert "shuffle_partitions" in str(excinfo.value)


def test_load_config_errors(tmp_path, monkeypatch):
    with pytest.raises(ConfigError):
        cl.load_config("staging", config_dir=str(tmp_path))
    with pytest.raises(ConfigError):
        cl.load_config("dev", config_dir=str(tmp_path / "missing"))
    with pytest.raises(ConfigError):
        cl.load_config("dev", config_dir=str(tmp_path))       # no base.yaml


# ---------------------------------------------------------------------------------------------
# JobConfig
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def job_cfg():
    return cl.JobConfig({
        "spark": {"shuffle_partitions": 50, "extra_conf": {"spark.serializer": "kryo"}, "flags": "a, b"},
        "audit": {"enabled": "false", "count": "12", "ratio": "0.5"},
        "empty": "",
        "items": [1, 2],
    }, "dev")


def test_job_config_lookups(job_cfg):
    assert job_cfg.get("spark.shuffle_partitions") == 50
    assert job_cfg.get("spark.extra_conf.spark.serializer") == "kryo"
    assert job_cfg.get("spark.missing", "dflt") == "dflt"
    assert job_cfg["spark.shuffle_partitions"] == 50
    assert "spark.extra_conf" in job_cfg
    assert "spark.nope" not in job_cfg
    with pytest.raises(KeyError):
        job_cfg["spark.nope"]
    assert job_cfg.get_bool("audit.enabled") is False
    assert job_cfg.get_bool("audit.missing", True) is True
    assert job_cfg.get_int("audit.count") == 12
    assert job_cfg.get_float("audit.ratio") == 0.5
    assert job_cfg.get_list("spark.flags") == ["a", "b"]
    assert job_cfg.get_list("items") == [1, 2]
    assert job_cfg.get_list("missing", ["x"]) == ["x"]
    assert sorted(job_cfg.keys()) == ["audit", "empty", "items", "spark"]
    assert len(job_cfg) == 4


def test_job_config_require_and_section(job_cfg):
    assert job_cfg.require("spark.shuffle_partitions") == 50
    for key in ("spark.nope", "empty"):
        with pytest.raises(ConfigError) as excinfo:
            job_cfg.require(key)
        assert excinfo.value.key == key
    section = job_cfg.section("spark")
    assert isinstance(section, cl.JobConfig)
    assert section.get("extra_conf.spark.serializer") == "kryo"
    assert section.env == "dev"
    assert len(job_cfg.section("does.not.exist")) == 0
    with pytest.raises(ConfigError):
        job_cfg.section("spark.shuffle_partitions")
    with pytest.raises(ConfigError):
        job_cfg.get_int("spark.flags")


def test_job_config_is_not_mutated_through_returned_values(job_cfg):
    extra = job_cfg.get("spark.extra_conf")
    extra["spark.serializer"] = "java"
    data = job_cfg.as_dict()
    data["spark"]["shuffle_partitions"] = 1
    assert job_cfg.get("spark.extra_conf.spark.serializer") == "kryo"
    assert job_cfg.get("spark.shuffle_partitions") == 50


def test_with_overrides_returns_new_object(job_cfg):
    changed = job_cfg.with_overrides({"spark.shuffle_partitions": 7, "audit": {"enabled": True}})
    assert changed.get("spark.shuffle_partitions") == 7
    assert changed.get("audit.enabled") is True
    assert changed.get("audit.count") == "12"
    assert job_cfg.get("spark.shuffle_partitions") == 50
    assert changed != job_cfg
    assert job_cfg == cl.JobConfig(job_cfg.as_dict(), "dev")


def test_as_job_config_variants(job_cfg):
    assert cl.as_job_config(job_cfg) is job_cfg
    wrapped = cl.as_job_config({"env": "qa", "a": 1})
    assert wrapped.env == "qa" and wrapped.get("a") == 1
    with pytest.raises(ConfigError):
        cl.as_job_config(["not", "a", "mapping"])
    with pytest.raises(ConfigError):
        cl.JobConfig(["bad"], "dev")


# ---------------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------------
def test_get_env(monkeypatch):
    monkeypatch.delenv("SA_ENV", raising=False)
    assert cl.get_env() == "dev"
    monkeypatch.setenv("SA_ENV", " PROD ")
    assert cl.get_env() == "prod"
    monkeypatch.setenv("SA_ENV", "uat")
    with pytest.raises(ConfigError):
        cl.get_env()


def test_default_config_dir(monkeypatch, tmp_path, config_dir):
    monkeypatch.setenv("SA_CONFIG_DIR", str(tmp_path))
    assert cl.default_config_dir() == str(tmp_path)
    monkeypatch.delenv("SA_CONFIG_DIR")
    assert os.path.samefile(cl.default_config_dir(), str(config_dir))


def test_load_yaml(tmp_path):
    empty = _write(tmp_path / "empty.yaml", "")
    assert cl.load_yaml(str(empty)) == {}
    broken = _write(tmp_path / "broken.yaml", "a: [1, 2\n")
    with pytest.raises(ConfigError):
        cl.load_yaml(str(broken))
    with pytest.raises(ConfigError):
        cl.load_yaml(str(tmp_path / "missing.yaml"))


def test_deep_merge_does_not_mutate_inputs():
    base = {"a": {"b": 1, "c": [1]}, "x": 1}
    override = {"a": {"b": 2, "d": 3}, "x": None}
    merged = cl.deep_merge(base, override)
    assert merged == {"a": {"b": 2, "c": [1], "d": 3}, "x": None}
    assert base == {"a": {"b": 1, "c": [1]}, "x": 1}
    merged["a"]["c"].append(2)
    assert base["a"]["c"] == [1]


@pytest.mark.parametrize("raw, existing, expected", [
    ("true", None, True), ("OFF", None, False), ("null", None, None), ("42", None, 42),
    ("-1.5", None, -1.5), ("0750", None, "0750"), ("[a, b]", None, ["a", "b"]), ("text", None, "text"),
    ("1", False, True), ("9", 3, 9), ("2.5", 1.0, 2.5), ("a,b", ["x"], ["a", "b"]), ("123", "s", "123"),
    ("{k: v}", {"k": "old"}, {"k": "v"}),
])
def test_coerce_value(raw, existing, expected):
    assert cl.coerce_value(raw, existing) == expected


def test_coerce_value_rejects_impossible_conversions():
    with pytest.raises(ConfigError):
        cl.coerce_value("maybe", True)
    with pytest.raises(ConfigError):
        cl.coerce_value("scalar", {"k": 1})


# ---------------------------------------------------------------------------------------------
# .properties
# ---------------------------------------------------------------------------------------------
def test_load_properties_syntax_and_substitution(tmp_path, monkeypatch):
    monkeypatch.setenv("SA_TEST_QUEUE", "root.synthmart.etl")
    path = _write(tmp_path / "job.properties", r"""
        # Oozie coordinator properties
        ! old style comment
        nameNode=hdfs://nameservice1
        jobTracker : yarn-rm.cdh.synthmart.example:8032
        queueName ${SA_TEST_QUEUE}
        appBase=${nameNode}/apps/synthmart
        oozie.coord.application.path=${appBase}/oozie/coord_daily_master
        workflowPath=${appBase}/oozie/${wfName}
        start=${coord:formatTime(coord:nominalTime(), 'yyyy-MM-dd')}
        wfId=${wf:id()}
        emailTo=retail-data-eng@synthmart.example,\
                retail-data-oncall@synthmart.example
        tabbed=a\tb
        unicode=café
        key\ with\ spaces=value
        empty=
    """)
    props = cl.load_properties(str(path), variables={"wfName": "wf_daily_master"})
    assert props["nameNode"] == "hdfs://nameservice1"
    assert props["jobTracker"] == "yarn-rm.cdh.synthmart.example:8032"
    assert props["queueName"] == "root.synthmart.etl"
    assert props["oozie.coord.application.path"] == "hdfs://nameservice1/apps/synthmart/oozie/coord_daily_master"
    assert props["workflowPath"] == "hdfs://nameservice1/apps/synthmart/oozie/wf_daily_master"
    assert props["start"] == "${coord:formatTime(coord:nominalTime(), 'yyyy-MM-dd')}"
    assert props["wfId"] == "${wf:id()}"
    assert props["emailTo"] == "retail-data-eng@synthmart.example,retail-data-oncall@synthmart.example"
    assert props["tabbed"] == "a\tb"
    assert props["unicode"] == "café"
    assert props["key with spaces"] == "value"
    assert props["empty"] == ""
    assert list(props)[0] == "nameNode"


def test_load_properties_unresolved_and_circular(tmp_path):
    path = _write(tmp_path / "loop.properties", """
        a=${b}
        b=${a}
    """)
    with pytest.raises(ConfigError):
        cl.load_properties(str(path))
    unresolved = _write(tmp_path / "plain.properties", "x=${not.defined}/y\n")
    assert cl.load_properties(str(unresolved))["x"] == "${not.defined}/y"
    with pytest.raises(ConfigError):
        cl.load_properties(str(tmp_path / "missing.properties"))


def test_load_properties_parses_repo_log4j_file(config_dir):
    props = cl.load_properties(str(config_dir / "logging" / "log4j.properties"))
    assert props["log4j.rootCategory"] == "WARN, console"
    assert props["log4j.appender.console.layout.ConversionPattern"] == props["log.pattern"]
    assert props["log4j.appender.rolling.File"] == "${spark.yarn.app.container.log.dir}/spark-store-analytics.log"
    assert props["log4j.logger.org.apache.hadoop.hive.metastore.HiveMetaStore"] == "ERROR, console"


@pytest.mark.parametrize("relative", [
    "base.yaml",
    "environments/dev.yaml",
    "environments/qa.yaml",
    "environments/prod.yaml",
    "spark/job_profiles.yaml",
    "logging/logging.yaml",
])
def test_core_yaml_files_are_safe_loadable(config_dir, relative):
    with open(str(config_dir / relative)) as handle:
        data = yaml.safe_load(handle)
    assert isinstance(data, dict)
    assert data
