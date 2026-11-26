"""Lookup of Avro schemas kept next to the landing data.

Schemas live under /data/landing/_schemas/<name>_v<N>.avsc; the raw Avro table
points at the current one through its ``avro.schema.url`` table property.
"""

import json

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names
from synthmart.common.paths import SCHEMA_ROOT, join

SCHEMAS = {
    "applications": {"v2": "application_v2.avsc", "v3": "application_v3.avsc"},
}
TABLE_FOR_SOURCE = {"applications": tn.RAW_APPLICATIONS}


def _version_number(version):
    return int(version.lstrip("v"))


def latest_version(source):
    return max(SCHEMAS[source], key=_version_number)


def schema_url(source, version=None):
    version = version or latest_version(source)
    return join(SCHEMA_ROOT, SCHEMAS[source][version])


def field_names(avsc_text):
    schema = json.loads(avsc_text)
    if schema.get("type") != "record":
        raise ValueError("expected an Avro record schema")
    return [f["name"] for f in schema.get("fields", [])]


def compatibility_problems(avsc_text, source):
    """Fields the raw table expects but the schema lacks, and vice versa."""
    table_cols = column_names(TABLE_FOR_SOURCE[source], include_partitions=False)
    fields = field_names(avsc_text)
    problems = ["schema missing %s" % c for c in table_cols if c not in fields]
    problems += ["table missing %s" % f for f in fields if f not in table_cols]
    return problems
