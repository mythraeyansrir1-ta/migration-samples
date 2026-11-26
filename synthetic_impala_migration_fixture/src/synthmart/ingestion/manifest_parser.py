"""Parse the delivery manifest that accompanies each landing drop.

Manifest lines look like::

    source|file_name|record_count|md5|delivered_ts
    transactions|txn_20240331_b01.psv|1532|9f2c...|2024-03-31T23:10:04

Lines starting with '#' are comments.
"""

import functools
from collections import namedtuple

ManifestEntry = namedtuple("ManifestEntry", ["source", "file_name", "record_count", "md5", "delivered_ts"])

HEADER = "source|file_name|record_count|md5|delivered_ts"


def parse_line(line):
    parts = [p.strip() for p in line.strip().split("|")]
    if len(parts) != 5:
        raise ValueError("bad manifest line: %r" % line)
    source, file_name, count, md5, delivered = parts
    return ManifestEntry(source, file_name, int(count), md5.lower(), delivered)


def parse_manifest(text):
    entries = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped == HEADER:
            continue
        entries.append(parse_line(stripped))
    return entries


class ManifestBatch(object):
    """Groups manifest entries for one source; ``collect`` returns plain tuples."""

    def __init__(self, entries):
        self.entries = list(entries)

    def for_source(self, source):
        return ManifestBatch(e for e in self.entries if e.source == source)

    def total_records(self):
        return functools.reduce(lambda acc, e: acc + e.record_count, self.entries, 0)

    def collect(self):
        return [tuple(e) for e in self.entries]

    def sources(self):
        return sorted(set(map(lambda e: e.source, self.entries)))


def total_records(entries):
    return ManifestBatch(entries).total_records()
