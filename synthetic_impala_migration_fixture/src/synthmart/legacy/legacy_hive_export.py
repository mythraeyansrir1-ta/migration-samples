"""Legacy mart export (Python 2.7).

Dumps synth_mart.customer_360 to a local CSV through beeline, then pushes it
to the exports area on HDFS. Replaced by reporting.csv_exporter.
"""
import commands
import sys

from legacy_utils import ensure_local_dir, hdfs_du, human_size

INPUTS = ["synth_mart.customer_360"]
OUTPUTS = ["/data/curated/exports/customer_360_legacy"]

BEELINE_URL = "jdbc:hive2://hiveserver.example.invalid:10000/default;principal=hive/_HOST@EXAMPLE.INVALID"
LOCAL_STAGING = "/tmp/legacy_export"


def export(run_date):
    ensure_local_dir(LOCAL_STAGING)
    local = "%s/customer_360_%s.csv" % (LOCAL_STAGING, run_date)
    query = "SELECT customer_id, segment, region, active_accounts, total_balance FROM synth_mart.customer_360"
    cmd = 'beeline -u "%s" --outputformat=csv2 --showHeader=true -e "%s" > %s' % (BEELINE_URL, query, local)
    print "running:", cmd
    status, out = commands.getstatusoutput(cmd)
    if status != 0:
        print >>sys.stderr, "beeline failed:", out
        return 1
    target = "/data/curated/exports/customer_360_legacy/run_date=%s" % run_date
    commands.getstatusoutput("hdfs dfs -mkdir -p %s" % target)
    commands.getstatusoutput("hdfs dfs -put -f %s %s/" % (local, target))
    print "exported", human_size(hdfs_du(target))
    return 0


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print "usage: legacy_hive_export.py <run_date>"
        sys.exit(1)
    sys.exit(export(sys.argv[1]))
