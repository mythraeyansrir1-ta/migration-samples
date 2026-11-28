"""Tests for store_analytics.common.spark_session (SparkSession builder and HiveContext are faked)."""
import pytest

from store_analytics.common import spark_session as ss
from store_analytics.common.config_loader import load_config
from store_analytics.common.exceptions import ConfigError


class FakeContext(object):
    applicationId = "application_1700000000000_0042"
    master = "yarn"

    def __init__(self):
        self.levels = []

    def setLogLevel(self, level):  # noqa: N802
        self.levels.append(level)


class FakeSession(object):
    version = "2.4.0-cdh6.3.4"

    def __init__(self):
        self.sparkContext = FakeContext()
        self.stopped = False

    def sql(self, statement):
        return statement

    def stop(self):
        self.stopped = True


class FakeBuilder(object):
    def __init__(self, error=None):
        self.app_name = None
        self.conf = {}
        self.hive = False
        self.error = error
        self.session = FakeSession()

    def appName(self, name):  # noqa: N802
        self.app_name = name
        return self

    def config(self, key, value):
        self.conf[key] = value
        return self

    def enableHiveSupport(self):  # noqa: N802
        self.hive = True
        return self

    def getOrCreate(self):  # noqa: N802
        if self.error:
            raise self.error
        return self.session


@pytest.fixture
def prod_config(config_dir):
    return load_config("prod", config_dir=str(config_dir))


def test_app_naming(job_config):
    assert ss.build_app_name("build_fact_sales", job_config) == "synthmart-dev-build_fact_sales"
    assert ss.build_app_name("synthmart-dev-build_fact_sales", job_config) == "synthmart-dev-build_fact_sales"
    assert ss.job_name_from_app_name("synthmart-dev-stage_returns", job_config) == "stage_returns"
    assert ss.job_name_from_app_name("stage_returns", job_config) == "stage_returns"


def test_resolve_profile_precedence(job_config):
    assert ss.resolve_profile_name("build_fact_sales", job_config, requested="small") == "small"
    assert ss.resolve_profile_name("build_fact_sales", job_config) == "large"
    assert ss.resolve_profile_name("adhoc_job", job_config, fallback="small") == "small"
    assert ss.resolve_profile_name("adhoc_job", job_config) == "medium"
    assert ss.resolve_profile_name("adhoc_job", job_config, fallback="nope") == "medium"
    with pytest.raises(ConfigError):
        ss.resolve_profile_name("build_fact_sales", job_config, requested="gigantic")
    broken = job_config.with_overrides({"spark_profiles.job_overrides.build_fact_sales": "gigantic"})
    assert ss.resolve_profile_name("build_fact_sales", broken, fallback="small") == "small"
    assert "heavy" in ss.available_profiles(job_config)


def test_profile_settings_are_strings_and_skip_descriptions(job_config):
    settings = ss.profile_settings("medium", job_config)
    assert settings["spark.executor.instances"] == "3"          # dev override
    assert settings["spark.sql.shuffle.partitions"] == "50"
    assert settings["spark.dynamicAllocation.enabled"] == "true"
    assert "description" not in settings
    assert ss.profile_settings("undefined", job_config) == {}


def test_build_spark_conf_layers(job_config):
    conf = ss.build_spark_conf("build_fact_sales", job_config, extra_conf={"spark.sql.shuffle.partitions": 77,
                                                                         "spark.speculation": None})
    assert conf["spark.app.name"] == "synthmart-dev-build_fact_sales"
    assert conf["spark.master"] == "yarn"
    assert conf["spark.submit.deployMode"] == "client"
    assert conf["spark.yarn.queue"] == "root.synthmart.dev"
    assert conf["spark.synthmart.profile"] == "large"
    assert conf["spark.executor.memory"] == "8g"                  # dev large profile
    assert conf["spark.sql.shuffle.partitions"] == "77"          # caller wins
    assert "spark.speculation" not in conf                        # None removes
    assert conf["spark.serializer"] == "org.apache.spark.serializer.KryoSerializer"
    assert conf["spark.sql.autoBroadcastJoinThreshold"] == "134217728"   # large profile beats the env knob
    small = ss.build_spark_conf("build_dim_store", job_config)
    assert small["spark.sql.autoBroadcastJoinThreshold"] == str(32 * 1024 * 1024)   # dev broadcast_threshold_mb
    assert conf["spark.sql.warehouse.dir"] == "hdfs://nameservice1/user/hive/warehouse"
    assert conf["spark.hadoop.hive.metastore.uris"] == "thrift://hms01-dev.cdh.synthmart.example:9083"
    assert conf["spark.yarn.tags"] == "synthmart,dev,build_fact_sales"
    assert conf["spark.executorEnv.PYSPARK_PYTHON"].endswith("/python")
    assert "spark.yarn.principal" not in conf                     # client mode uses the ticket cache
    assert all(isinstance(value, str) for value in conf.values())


def test_heavy_profile_in_prod_uses_heavy_queue_and_keytab(prod_config):
    conf = ss.build_spark_conf("feat_basket_affinity", prod_config)
    assert conf["spark.synthmart.profile"] == "heavy"
    assert conf["spark.yarn.queue"] == "root.synthmart.heavy"
    assert conf["spark.sql.shuffle.partitions"] == "4000"
    assert conf["spark.yarn.principal"] == "svc_synthmart@SYNTHMART.EXAMPLE"
    assert conf["spark.yarn.keytab"].endswith(".keytab")
    assert conf["spark.yarn.access.hadoopFileSystems"] == "hdfs://nameservice1"
    assert conf["spark.blacklist.enabled"] == "true"


def test_kerberos_variants(job_config):
    cluster = job_config.with_overrides({"spark.deploy_mode": "cluster"})
    assert "spark.yarn.keytab" in ss.kerberos_conf(cluster)
    assert ss.kerberos_conf(job_config.with_overrides({"kerberos.enabled": False})) == {}
    missing = cluster.with_overrides({"kerberos.keytab": None})
    with pytest.raises(ConfigError):
        ss.kerberos_conf(missing)


def test_hive_settings_only_with_hive_support(job_config):
    conf = ss.build_spark_conf("stage_returns", job_config.with_overrides({"spark.enable_hive_support": False}))
    assert "spark.sql.warehouse.dir" not in conf
    assert ss.py_files_hint(job_config) == "hdfs://nameservice1/apps/synthmart/python/store_analytics.zip"
    with_py_files = job_config.with_overrides({"spark.py_files": "hdfs://nameservice1/tmp/sa.zip"})
    assert ss.build_spark_conf("stage_returns", with_py_files)["spark.submit.pyFiles"] == "hdfs://nameservice1/tmp/sa.zip"


def test_render_submit_args():
    args = ss.render_submit_args({"spark.app.name": "x", "spark.master": "yarn", "spark.executor.cores": "4"})
    assert args == ["--conf", "spark.executor.cores=4"]


def test_get_spark_session_uses_builder(job_config, monkeypatch):
    builder = FakeBuilder()
    monkeypatch.setattr(ss, "_session_builder", lambda: builder)
    monkeypatch.delenv("SA_SPARK_MASTER", raising=False)
    spark = ss.get_spark_session("build_dim_store", job_config)
    assert spark is builder.session
    assert builder.app_name == "synthmart-dev-build_dim_store"
    assert builder.conf["spark.master"] == "yarn"
    assert builder.conf["spark.synthmart.profile"] == "small"
    assert builder.hive is True
    assert spark.sparkContext.levels == ["WARN"]


def test_get_spark_session_master_override_and_no_hive(job_config, monkeypatch):
    builder = FakeBuilder()
    monkeypatch.setattr(ss, "_session_builder", lambda: builder)
    monkeypatch.setenv("SA_SPARK_MASTER", "local[2]")
    ss.get_spark_session("build_dim_store", job_config, profile="medium", enable_hive=False)
    assert builder.conf["spark.master"] == "local[2]"
    assert builder.conf["spark.synthmart.profile"] == "medium"
    assert builder.hive is False


def test_get_spark_session_without_hive_classes(job_config, monkeypatch):
    error = Exception("Unable to instantiate SparkSession with Hive support because Hive classes are not found.")
    monkeypatch.setattr(ss, "_session_builder", lambda: FakeBuilder(error=error))
    with pytest.raises(ConfigError):
        ss.get_spark_session("build_dim_store", job_config)
    monkeypatch.setattr(ss, "_session_builder", lambda: FakeBuilder(error=RuntimeError("yarn down")))
    with pytest.raises(RuntimeError):
        ss.get_spark_session("build_dim_store", job_config)


def test_get_legacy_contexts_with_fake_classes(job_config, monkeypatch):
    created = {}

    class FakeConf(object):
        def __init__(self):
            self.values = {}

        def setAppName(self, name):  # noqa: N802
            self.values["spark.app.name"] = name
            return self

        def set(self, key, value):
            self.values[key] = value
            return self

    class FakeSparkContext(object):
        @classmethod
        def getOrCreate(cls, conf=None):  # noqa: N802
            created["conf"] = conf
            return "sc"

    class FakeHiveContext(object):
        def __init__(self, sc):
            self.sc = sc
            self.settings = {}
            created["hive"] = self

        def setConf(self, key, value):  # noqa: N802
            self.settings[key] = value

    monkeypatch.setattr(ss, "_legacy_sql_classes", lambda: (FakeConf, FakeSparkContext, FakeHiveContext))
    sc, hive_context = ss.get_legacy_contexts("old_sales_aggregator", job_config)
    assert sc == "sc"
    assert hive_context.sc == "sc"
    assert created["conf"].values["spark.app.name"] == "synthmart-dev-old_sales_aggregator"
    assert hive_context.settings["hive.exec.dynamic.partition.mode"] == "nonstrict"
    assert hive_context.settings["hive.exec.max.dynamic.partitions"] == "2000"


def test_get_sql_context(monkeypatch):
    calls = []

    class FakeSQLContext(object):
        def __init__(self, sc, session=None):
            calls.append(("init", sc, session))

        @classmethod
        def getOrCreate(cls, sc):  # noqa: N802
            calls.append(("getOrCreate", sc))
            return "ctx"

    monkeypatch.setattr(ss, "_sql_context_class", lambda: FakeSQLContext)
    session = FakeSession()
    assert isinstance(ss.get_sql_context(session), FakeSQLContext)
    assert ss.get_sql_context(session.sparkContext) == "ctx"
    assert calls[0] == ("init", session.sparkContext, session)
    assert calls[1] == ("getOrCreate", session.sparkContext)


def test_stop_spark_session():
    assert ss.stop_spark_session(None) is False
    session = FakeSession()
    assert ss.stop_spark_session(session) is True and session.stopped

    class Broken(object):
        def stop(self):
            raise RuntimeError("already stopped")
    assert ss.stop_spark_session(Broken()) is False


def test_session_summary():
    summary = ss.session_summary(FakeSession())
    assert summary["application_id"].startswith("application_")
    assert summary["spark_version"].startswith("2.4")


def test_main_prints_submit_arguments(config_dir, capsys):
    assert ss.main(["--job", "build_fact_sales", "--env", "prod", "--config-dir", str(config_dir)]) == 0
    out = capsys.readouterr().out
    assert "--conf spark.yarn.queue=root.synthmart.etl" in out
    assert "spark.executor.memory=16g" in out
    assert ss.main(["--job", "stage_returns", "--env", "dev", "--config-dir", str(config_dir),
                    "--format", "properties"]) == 0
    assert "spark.app.name synthmart-dev-stage_returns" in capsys.readouterr().out
