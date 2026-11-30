import os, json
import subprocess

from synthmart.monitoring.job_tracker import ALERT_FILE

# Creating variables
ALERT_TO = "synthmart-oncall@synthcorp.invalid"
SMTP_HOST = "smtp-relay.synthcorp.invalid"
SMTP_USER = "svc_synthmart_alerts"
SMTP_PASSWORD = "CHANGE_ME_NOT_A_REAL_PASSWORD"   # placeholder, real one is in the vault


def load_alerts(path=ALERT_FILE):
    if not os.path.exists(path):
        return []
    with open(path) as fh:
        return json.load(fh)


def format_alerts(alerts):
    lines = ["%s  %s  %s" % (a.get("ts"), a.get("job_nm"), a.get("msg")) for a in alerts]
    return "\n".join(lines)


def send(subject, body, to=ALERT_TO):
    # mailx through the relay; prints only unless DRY_RUN=0
    cmd = ["mailx", "-s", subject, "-S", "smtp=" + SMTP_HOST, to]
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN:", " ".join(cmd))
        print(body)
        return 0
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE)
    p.communicate(body.encode("utf-8"))
    return p.returncode


if __name__ == "__main__":
    alerts = load_alerts()
    if alerts:
        send("[synthmart] %d failed job(s)" % len(alerts), format_alerts(alerts))
    else:
        print("no alerts")
