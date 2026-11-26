import types

from synthmart.common import hdfs_utils as hu


def test_shell_commands_are_dry_run_by_default():
    assert hu.move("/data/landing/a", "/data/landing/_archive/a") == "hdfs dfs -mv /data/landing/a /data/landing/_archive/a"
    assert hu.mkdirs("/data/landing/x") == "hdfs dfs -mkdir -p /data/landing/x"
    assert hu.delete("/tmp/x") == "hdfs dfs -rm -r /tmp/x"
    assert hu.delete("/tmp/x", skip_trash=True) == "hdfs dfs -rm -r -skipTrash /tmp/x"
    assert hu.touchz("/data/landing/a/_SUCCESS").endswith("-touchz /data/landing/a/_SUCCESS")


class _Path(object):
    def __init__(self, p):
        self.p = p

    def toString(self):
        return self.p


class _Status(object):
    def __init__(self, path, length):
        self._path, self._len = path, length

    def getPath(self):
        return _Path(self._path)

    def getLen(self):
        return self._len


class _Iter(object):
    def __init__(self, items):
        self.items = list(items)

    def hasNext(self):
        return bool(self.items)

    def next(self):
        return self.items.pop(0)


class FakeFS(object):
    def __init__(self, files):
        self.files = files  # path -> size

    def exists(self, path):
        return path.toString() in self.files

    def listStatus(self, path):
        return [_Status(p, s) for p, s in sorted(self.files.items()) if p.startswith(path.toString() + "/")]

    def listFiles(self, path, recursive):
        return _Iter(self.listStatus(path))


def _fake_spark(files):
    fs = FakeFS(files)
    hadoop_fs = types.SimpleNamespace(Path=_Path, FileSystem=types.SimpleNamespace(get=lambda conf: fs))
    jvm = types.SimpleNamespace(org=types.SimpleNamespace(apache=types.SimpleNamespace(
        hadoop=types.SimpleNamespace(fs=hadoop_fs))))
    jsc = types.SimpleNamespace(hadoopConfiguration=lambda: object())
    return types.SimpleNamespace(_jvm=jvm, _jsc=jsc)


def test_filesystem_helpers_through_jvm_gateway():
    base = "/data/landing/accounts/load_date=2024-03-31"
    spark = _fake_spark({base + "/_SUCCESS": 0, base + "/part-0000.csv": 64 * 1024 * 1024,
                         base + "/part-0001.csv": 1024})
    assert hu.path_exists(spark, base + "/part-0000.csv")
    assert hu.has_success_marker(spark, base)
    assert len(hu.list_dir(spark, base)) == 3
    assert hu.count_small_files(spark, base) == (2, 3)
