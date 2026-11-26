"""Grab-bag of helpers from the Python 2 code base.

Still imported by the other legacy modules. Python 2 only.
"""
import commands
import os
import sys

INPUTS = []
OUTPUTS = []

HDFS_TMP = "/user/analytics/tmp/legacy"
LOCAL_DIR_MODE = 0755
BYTES_PER_GB = 1024L * 1024L * 1024L


def ensure_local_dir(path):
    if not os.path.isdir(path):
        os.makedirs(path, LOCAL_DIR_MODE)
    return path


def hdfs_du(path):
    status, output = commands.getstatusoutput("hdfs dfs -du -s %s" % path)
    if status != 0:
        print >>sys.stderr, "du failed for", path
        return 0L
    return long(output.split()[0])


def human_size(n):
    return "%.1f GB" % (float(n) / BYTES_PER_GB)


def dict_to_conf(d):
    out = []
    for k, v in sorted(d.iteritems()):
        out.append("--conf %s=%s" % (k, v))
    return " ".join(out)


def to_text(value):
    if isinstance(value, unicode):
        return value.encode("utf-8")
    return str(value)


def chunks(seq, size):
    for i in xrange(0, len(seq), size):
        yield seq[i:i + size]


if __name__ == "__main__":
    for p in sys.argv[1:]:
        print p, human_size(hdfs_du(p))
