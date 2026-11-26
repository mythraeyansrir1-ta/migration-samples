"""HDFS helpers.

Two styles coexist (as they do in most CDH-era code bases):
  * ``hdfs dfs`` shell commands, built as lists and run only when dry_run=False
  * the Hadoop FileSystem API reached through the Spark JVM gateway (spark._jvm)
"""

import subprocess

from synthmart.common.paths import success_marker


def hdfs_cmd(*args):
    return ["hdfs", "dfs"] + list(args)


def _run(cmd, dry_run):
    if dry_run:
        return " ".join(cmd)
    return subprocess.check_call(cmd)


def move(src, dst, dry_run=True):
    return _run(hdfs_cmd("-mv", src, dst), dry_run)


def mkdirs(path, dry_run=True):
    return _run(hdfs_cmd("-mkdir", "-p", path), dry_run)


def delete(path, skip_trash=False, dry_run=True):
    args = ["-rm", "-r"] + (["-skipTrash"] if skip_trash else []) + [path]
    return _run(hdfs_cmd(*args), dry_run)


def touchz(path, dry_run=True):
    return _run(hdfs_cmd("-touchz", path), dry_run)


def _filesystem(spark):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    return jvm.org.apache.hadoop.fs.FileSystem.get(conf), jvm


def path_exists(spark, path):
    fs, jvm = _filesystem(spark)
    return fs.exists(jvm.org.apache.hadoop.fs.Path(path))


def list_dir(spark, path):
    fs, jvm = _filesystem(spark)
    return [s.getPath().toString() for s in fs.listStatus(jvm.org.apache.hadoop.fs.Path(path))]


def has_success_marker(spark, path):
    return path_exists(spark, success_marker(path))


def count_small_files(spark, path, threshold_bytes=32 * 1024 * 1024):
    fs, jvm = _filesystem(spark)
    files = fs.listFiles(jvm.org.apache.hadoop.fs.Path(path), True)
    small = total = 0
    while files.hasNext():
        status = files.next()
        total += 1
        if status.getLen() < threshold_bytes:
            small += 1
    return small, total
