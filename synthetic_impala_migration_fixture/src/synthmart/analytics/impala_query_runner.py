"""Run read-only queries against Impala through the impyla DB-API client.

Used by notebooks and reports that need low-latency reads of the marts. The
client library is imported lazily so the module can be imported (and tested)
on machines without impyla installed. No connection is opened at import time.
"""

from synthmart.common.secrets import get_secret

DEFAULT_HOST = "impala-coordinator.example.invalid"
DEFAULT_PORT = 21050


def connection_params(host=None, port=None, use_kerberos=True):
    params = {
        "host": host or get_secret("SYNTH_IMPALA_HOST", DEFAULT_HOST),
        "port": int(port or DEFAULT_PORT),
        "use_ssl": True,
        "timeout": 300,
    }
    if use_kerberos:
        params.update(auth_mechanism="GSSAPI", kerberos_service_name="impala")
    else:
        params.update(auth_mechanism="LDAP",
                      user=get_secret("SYNTH_IMPALA_USER"),
                      password=get_secret("SYNTH_IMPALA_PASSWORD"))
    return params


def is_read_only(sql):
    first = sql.strip().split(None, 1)[0].upper() if sql.strip() else ""
    return first in ("SELECT", "WITH", "SHOW", "DESCRIBE", "EXPLAIN")


def rows_to_dicts(description, rows):
    names = [d[0] for d in description]
    return [dict(zip(names, row)) for row in rows]


def query(sql, params=None, dry_run=True, **conn_kwargs):
    if not is_read_only(sql):
        raise ValueError("impala_query_runner only runs read-only statements")
    if dry_run:
        return {"sql": sql, "connection": connection_params(**conn_kwargs)}
    from impala.dbapi import connect

    conn = connect(**connection_params(**conn_kwargs))
    try:
        cursor = conn.cursor()
        cursor.execute(sql, params or {})
        return rows_to_dicts(cursor.description, cursor.fetchall())
    finally:
        conn.close()
