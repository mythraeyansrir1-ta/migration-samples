"""Small-files report over the managed and curated table locations."""

from synthmart.common.catalog_columns import HDFS_LOCATIONS
from synthmart.common.hdfs_utils import count_small_files
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.common.paths import export_path

JOB_NAME = "small_files_report"
INPUTS = ["/data/curated/stage", "/warehouse/tablespace/managed/hive", "/warehouse/tablespace/external/hive",
          "/user/analytics/features"]
OUTPUTS = ["/data/curated/exports/small_files_report"]

LOG = get_logger(__name__)
RATIO_THRESHOLD = 0.5


def small_file_ratio(small, total):
    return round(float(small) / total, 3) if total else 0.0


def flag(table_stats, threshold=RATIO_THRESHOLD):
    """table_stats: {table: (small, total)} -> sorted [(table, ratio)] above threshold."""
    flagged = [(t, small_file_ratio(s, n)) for t, (s, n) in table_stats.items()
               if small_file_ratio(s, n) > threshold]
    return sorted(flagged, key=lambda x: -x[1])


def run(spark, run_date, dry_run=False):
    stats = {}
    for table, location in sorted(HDFS_LOCATIONS.items()):
        if not location.startswith(tuple(INPUTS)):
            continue
        try:
            stats[table] = count_small_files(spark, location)
        except Exception as err:  # missing directories are reported, not fatal
            LOG.warning("cannot list %s: %s", location, err)
    flagged = flag(stats)
    rows = [(t, r, stats[t][0], stats[t][1]) for t, r in flagged]
    if rows and not dry_run:
        df = spark.createDataFrame(rows, ["table_name", "small_ratio", "small_files", "total_files"])
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(
            export_path("small_files_report", run_date))
    return len(rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
