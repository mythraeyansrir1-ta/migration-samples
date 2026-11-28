"""Static checks of the Oozie workflows, coordinators and job properties under dags/ and config/oozie/."""
import os
import re
import xml.etree.ElementTree as ET

import pytest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, os.pardir))
WF_DIR = os.path.join(REPO, "dags", "workflows")
COORD_DIR = os.path.join(REPO, "dags", "coordinators")
PROPS_DIR = os.path.join(REPO, "config", "oozie")

WF_NS = "uri:oozie:workflow:0.5"
COORD_NS = "uri:oozie:coordinator:0.4"
EXPECTED_WORKFLOWS = ["wf_clickstream_hourly", "wf_daily_master", "wf_features_scoring_daily",
                      "wf_heavy_backfill_weekly", "wf_ingest_daily", "wf_maintenance_monthly",
                      "wf_marts_reporting_daily", "wf_stage_core_daily"]
EXPECTED_COORDINATORS = ["coord_clickstream_hourly", "coord_daily_master", "coord_heavy_backfill_weekly",
                         "coord_maintenance_monthly"]
# removed from scripts/ in RDE-2140 follow-up; wf_maintenance_monthly still calls it
# (listed in docs/known_defects_and_legacy.md)
KNOWN_MISSING = {"scripts/purge_old_snapshots.sh"}
SQL_RUNNER_DEFAULTS = {"raw_db", "stage_db", "core_db", "features_db", "mart_db", "audit_db", "udf_jar", "env"}
ARTIFACT_RE = re.compile(r"\$\{appBase\}/(scripts/[\w.\-]+|sql/[\w./\-]+|python/jobs/[\w.\-]+)")


def local(tag):
    return tag.split("}", 1)[-1]


def workflow_files():
    return sorted(os.path.join(WF_DIR, f) for f in os.listdir(WF_DIR) if f.endswith(".xml"))


def coordinator_files():
    return sorted(os.path.join(COORD_DIR, f) for f in os.listdir(COORD_DIR) if f.endswith(".xml"))


def parse(path):
    return ET.parse(path).getroot()


def repo_path_for(artifact):
    if artifact.startswith("python/jobs/"):
        return "src/store_analytics/jobs/" + artifact[len("python/jobs/"):]
    return artifact


def spark_args(action):
    for child in action:
        if local(child.tag) == "spark":
            return [arg.text for arg in child if local(arg.tag) == "arg"]
    return None


def arg_value(args, flag):
    return args[args.index(flag) + 1] if flag in args else None


def test_expected_files_present():
    assert [os.path.basename(p)[:-4] for p in workflow_files()] == EXPECTED_WORKFLOWS
    assert [os.path.basename(p)[:-4] for p in coordinator_files()] == EXPECTED_COORDINATORS
    assert sorted(os.listdir(PROPS_DIR)) == ["job-daily.properties", "job-heavy-weekly.properties",
                                             "job-hourly.properties", "job-maintenance-monthly.properties"]


@pytest.mark.parametrize("path", workflow_files(), ids=os.path.basename)
def test_workflow_structure(path):
    root = parse(path)
    assert root.tag == "{%s}workflow-app" % WF_NS
    children = [local(c.tag) for c in root]
    assert children[:4] == ["parameters", "global", "credentials", "start"]
    assert "end" in children and "kill" in children
    nodes = {c.get("name"): c for c in root if c.get("name")}
    transitions = [root.find("{%s}start" % WF_NS).get("to")]
    for node in root.iter():
        tag = local(node.tag)
        if tag in ("ok", "error", "case", "default", "join") and node.get("to"):
            transitions.append(node.get("to"))
        if tag == "path":
            transitions.append(node.get("start"))
    unknown = sorted(set(t for t in transitions if t not in nodes))
    assert unknown == [], "transitions to undefined nodes: %s" % unknown
    credentials = set(c.get("name") for c in root.find("{%s}credentials" % WF_NS))
    for name, node in nodes.items():
        if local(node.tag) == "action":
            assert node.find("{%s}ok" % WF_NS) is not None and node.find("{%s}error" % WF_NS) is not None, name
            if node.get("cred"):
                assert set(node.get("cred").split(",")) <= credentials, name
        if local(node.tag) == "decision":
            assert node.find(".//{%s}default" % WF_NS) is not None, name
    reachable_targets = set(transitions)
    orphans = [n for n, node in nodes.items() if local(node.tag) not in ("end",) and n not in reachable_targets]
    assert orphans == [], "unreachable nodes: %s" % orphans


@pytest.mark.parametrize("path", workflow_files(), ids=os.path.basename)
def test_workflow_artifacts_exist(path):
    text = open(path).read()
    missing = set()
    for artifact in ARTIFACT_RE.findall(text):
        rel = repo_path_for(artifact)
        if not os.path.exists(os.path.join(REPO, rel)):
            missing.add(rel)
    if os.path.basename(path) == "wf_maintenance_monthly.xml":
        assert missing == KNOWN_MISSING
    else:
        assert missing == set()


def test_sub_workflows_point_to_workflows():
    root = parse(os.path.join(WF_DIR, "wf_daily_master.xml"))
    paths = [e.text for e in root.iter() if local(e.tag) == "app-path"]
    names = [p.rsplit("/", 1)[-1] for p in paths]
    assert names == ["wf_ingest_daily", "wf_stage_core_daily", "wf_features_scoring_daily", "wf_marts_reporting_daily"]


@pytest.mark.parametrize("path", workflow_files(), ids=os.path.basename)
def test_spark_actions_name_their_steps(path, job_config):
    from store_analytics.common.cli import expand_steps
    from store_analytics.jobs import step_registry as sr
    from store_analytics.jobs.run_ingestion import resolve_feeds
    runner_group = {"run_staging": "staging", "run_core_build": "core", "run_features": "features",
                    "run_scoring": "scoring", "run_marts": "marts", "run_dq": "dq", "run_reports": "reports"}
    heavy_jobs = job_config.get("heavy_jobs") or {}
    root = parse(path)
    for action in root.iter("{%s}action" % WF_NS):
        args = spark_args(action)
        if args is None:
            continue
        jar = [c for c in action.iter() if local(c.tag) == "jar"][0].text
        runner = jar.rsplit("/", 1)[-1][:-3]
        assert arg_value(args, "--config-dir") == "sa_config"
        assert arg_value(args, "--env") == "${envName}"
        if runner == "run_ingestion":
            feeds = arg_value(args, "--feed")
            assert feeds and resolve_feeds(feeds, [s for s in sr.steps_for("ingestion")])
        elif runner == "run_heavy_backfill":
            assert arg_value(args, "--job") in heavy_jobs
        else:
            steps = arg_value(args, "--step")
            assert steps, "%s: spark action without --step" % action.get("name")
            assert expand_steps(steps, sr.steps_for(runner_group[runner])) == \
                [s for s in sr.steps_for(runner_group[runner]) if s in steps.split(",")]


def file_hivevars(rel_path):
    text = open(os.path.join(REPO, rel_path)).read()
    used = set(re.findall(r"\$\{hivevar:(\w+)\}", text))
    defaults = set(re.findall(r"(?im)^\s*SET\s+hivevar:(\w+)\s*=", text))
    return used - defaults - SQL_RUNNER_DEFAULTS


@pytest.mark.parametrize("path", workflow_files(), ids=os.path.basename)
def test_hive2_actions_pass_required_hivevars(path):
    root = parse(path)
    for action in root.iter("{%s}action" % WF_NS):
        hive2 = [c for c in action if local(c.tag) == "hive2"]
        if not hive2:
            continue
        script = [c.text for c in hive2[0] if local(c.tag) == "script"][0]
        rel = script.replace("${appBase}/", "")
        assert rel.startswith("sql/") and os.path.isfile(os.path.join(REPO, rel)), rel
        params = set(p.text.split("=", 1)[0] for p in hive2[0] if local(p.tag) == "param")
        missing = file_hivevars(rel) - params
        assert missing == set(), "%s (%s) misses hivevars %s" % (action.get("name"), rel, sorted(missing))


def test_legacy_returns_path_and_dq_gate():
    stage = open(os.path.join(WF_DIR, "wf_stage_core_daily.xml")).read()
    assert "${useLegacyHiveStaging eq 'true'}" in stage and "normalize_return_reason.py" in stage
    master = open(os.path.join(WF_DIR, "wf_daily_master.xml")).read()
    assert "wf:actionData('dq_checks')['dq_status']" in master


def load_properties(path):
    from store_analytics.common.config_loader import load_properties as loader
    return loader(path)


@pytest.mark.parametrize("path", coordinator_files(), ids=os.path.basename)
def test_coordinator_structure_and_properties(path):
    root = parse(path)
    assert root.tag == "{%s}coordinator-app" % COORD_NS
    assert root.get("frequency").startswith("${coord:")
    name = os.path.basename(path)[:-4]
    props_file = {"coord_daily_master": "job-daily.properties", "coord_clickstream_hourly": "job-hourly.properties",
                  "coord_heavy_backfill_weekly": "job-heavy-weekly.properties",
                  "coord_maintenance_monthly": "job-maintenance-monthly.properties"}[name]
    props = load_properties(os.path.join(PROPS_DIR, props_file))
    assert props["oozie.coord.application.path"].endswith("/oozie/" + name)
    assert props["workflowPath"].rsplit("/", 1)[-1] in EXPECTED_WORKFLOWS
    text = open(path).read()
    variables = set(re.findall(r"\$\{([A-Za-z]\w*)\}", text)) - {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE"}
    missing = sorted(v for v in variables if v not in props)
    assert missing == [], "%s uses undefined properties %s" % (name, missing)
    datasets = set(d.get("name") for d in root.iter("{%s}dataset" % COORD_NS))
    for data_in in root.iter("{%s}data-in" % COORD_NS):
        assert data_in.get("dataset") in datasets


def test_properties_have_cluster_basics():
    for name in os.listdir(PROPS_DIR):
        props = load_properties(os.path.join(PROPS_DIR, name))
        for key in ("nameNode", "jobTracker", "queueName", "oozie.use.system.libpath", "appBase", "hiveJdbcUrl",
                    "hivePrincipal", "emailTo", "start", "end", "envName"):
            assert key in props, "%s lacks %s" % (name, key)
        assert props["nameNode"] == "hdfs://nameservice1"
        assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", open(os.path.join(PROPS_DIR, name)).read())
