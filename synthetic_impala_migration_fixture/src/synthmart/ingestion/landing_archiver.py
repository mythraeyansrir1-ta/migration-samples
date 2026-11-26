"""Move processed landing partitions into the archive area.

Uses ``hdfs dfs -mv`` so the move is a metadata-only rename on the NameNode.
Commands are only executed when SYNTH_EXECUTE_SHELL=1 and not a dry run.
"""

from synthmart.common.hdfs_utils import mkdirs, move
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.common.paths import archive_path, landing_path
from synthmart.ingestion.ingest_config import PYTHON_STAGED_SOURCES, SOURCE_CONFIG, shell_dry_run

JOB_NAME = "landing_archiver"
INPUTS = ["/data/landing"]
OUTPUTS = ["/data/landing/_archive"]

LOG = get_logger(__name__)
# bureau is keyed by batch_id and kept in place for the vendor reconciliation
ARCHIVED_SOURCES = tuple(s for s in PYTHON_STAGED_SOURCES if SOURCE_CONFIG[s]["partition"] == "load_date")


def archive_moves(run_date, sources=ARCHIVED_SOURCES):
    moves = []
    for source in sources:
        folder = SOURCE_CONFIG[source]["landing_dir"]
        moves.append((landing_path(folder, run_date), archive_path(folder, run_date)))
    return moves


def run(spark, run_date, dry_run=False):
    no_exec = shell_dry_run(dry_run)
    commands = []
    for src, dst in archive_moves(run_date):
        commands.append(mkdirs(dst.rsplit("/", 1)[0], dry_run=no_exec))
        commands.append(move(src, dst, dry_run=no_exec))
    for cmd in commands:
        LOG.info("%s", cmd)
    return len(commands)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
