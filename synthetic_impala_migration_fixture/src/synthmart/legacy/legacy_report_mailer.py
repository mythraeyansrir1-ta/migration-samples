"""Legacy daily report mailer (Python 2.7).

Queried the executive KPI view through HiveContext, rendered a plain-text
table and pushed it to the internal notification gateway with urllib2.
Kept for reference; reporting.email_digest builds the same content now.
"""
import sys
import urllib
import urllib2

from pyspark import SparkContext
from pyspark.sql import HiveContext

INPUTS = ["synth_mart.vw_executive_kpis"]
OUTPUTS = []

NOTIFY_URL = "https://notify-gateway.example.invalid/api/v1/send"
SMTP_RELAY = "smtp-relay.example.invalid"
SMTP_USER = "svc_report_mailer"
SMTP_PASSWORD = "CHANGE_ME_mailer_plaintext_pw"
RECIPIENTS = ["analytics-team@example.invalid"]


def render(rows):
    lines = ["%-12s %12s %18s" % ("txn_date", "txn_count", "amount_base_sum")]
    for r in rows:
        lines.append("%-12s %12d %18.2f" % (r.txn_date, r.txn_count, r.amount_base_sum))
    return "\n".join(lines)


def send(subject, body):
    payload = urllib.urlencode({
        "user": SMTP_USER,
        "password": SMTP_PASSWORD,
        "relay": SMTP_RELAY,
        "to": ",".join(RECIPIENTS),
        "subject": subject,
        "body": body,
    })
    try:
        resp = urllib2.urlopen(urllib2.Request(NOTIFY_URL, payload), timeout=30)
        print "gateway answered", resp.getcode()
    except urllib2.URLError, e:
        print >>sys.stderr, "send failed: %s" % `e`


def main(run_date, dry_run=True):
    sc = SparkContext(appName="legacy_report_mailer")
    hc = HiveContext(sc)
    rows = hc.sql("SELECT txn_date, txn_count, amount_base_sum FROM synth_mart.vw_executive_kpis "
                  "WHERE txn_date <= '%s' ORDER BY txn_date DESC LIMIT 7" % run_date).collect()
    body = render(rows)
    if dry_run:
        print body
    else:
        send("Daily KPIs %s" % run_date, body)
    sc.stop()


if __name__ == "__main__":
    main(sys.argv[1], dry_run="--send" not in sys.argv)
