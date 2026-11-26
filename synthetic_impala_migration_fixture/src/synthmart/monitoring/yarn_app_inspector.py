"""Parse ``yarn application -list`` output to find stale or duplicate synthmart apps."""

import subprocess

APP_PREFIX = "synthmart"
COLUMNS = ("application_id", "name", "type", "user", "queue", "state", "final_state", "progress", "tracking_url")


def list_cmd(states=("RUNNING", "ACCEPTED")):
    return ["yarn", "application", "-list", "-appStates", ",".join(states)]


def fetch(dry_run=True):
    cmd = list_cmd()
    if dry_run:
        return " ".join(cmd)
    return subprocess.check_output(cmd).decode("utf-8")


def parse_app_list(text):
    apps = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("application_"):
            continue
        parts = [p.strip() for p in line.split("\t")]
        if len(parts) < len(COLUMNS):
            parts += [""] * (len(COLUMNS) - len(parts))
        apps.append(dict(zip(COLUMNS, parts[:len(COLUMNS)])))
    return apps


def ours(apps, prefix=APP_PREFIX):
    return [a for a in apps if a["name"].startswith(prefix) or a["queue"].endswith(prefix)]


def duplicates(apps):
    seen, dupes = {}, []
    for app in apps:
        if app["name"] in seen:
            dupes.append(app["application_id"])
        else:
            seen[app["name"]] = app["application_id"]
    return dupes


def kill_cmd(application_id):
    return ["yarn", "application", "-kill", application_id]
