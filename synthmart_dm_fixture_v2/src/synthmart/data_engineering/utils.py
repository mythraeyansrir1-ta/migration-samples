import os, datetime, time
import json

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from lakeio.get_config import get_config
from lakeio.vault import get_secret

try:
    import jaydebeapi
except ImportError:  # jaydebeapi is only installed on the edge nodes
    jaydebeapi = None


SQL_SERVER_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
ORACLE_DRIVER = "oracle.jdbc.driver.OracleDriver"
MSSQL_JAR = "/opt/synth/jars/mssql-jdbc-9.2.1.jre8.jar"
DEFAULT_DATE_FMT = "%Y-%m-%d"


def _dry_run():
    return os.getenv("DRY_RUN", "1") != "0"


def get_sql_server_properties(environment, home_path):
    """Builds JDBC connection properties for the IQ SQL Server database.

    Args:
        environment (str): 'dev' or 'prod'.
        home_path (str): Home directory holding the local credential cache.

    Returns:
        tuple: (jdbc_url, properties dict)
    """
    cfg = get_config(environment)
    password = get_secret(cfg["service_user"], cfg["vault_folder"], environment, "SYNTH_VAULT_API_KEY")
    url = "jdbc:sqlserver://%s:1433;databaseName=%s;encrypt=true;trustServerCertificate=true" % (
        cfg["sql_server_host"], cfg["sql_server_db"])
    props = {
        "user": cfg["service_user"],
        "password": password,
        "driver": SQL_SERVER_DRIVER,
        "batchsize": "10000",
    }
    # home_path is where the old kerberos cache lived; kept for compatibility
    props["home_path"] = home_path
    return url, props


def write_data_to_db_env(df, table_name, environment, home_path, mode="overwrite"):
    """Writes a DataFrame to a SQL Server table in the given environment.

    Args:
        df (DataFrame): Data to load.
        table_name (str): Target table in the dbo schema.
        environment (str): 'dev' or 'prod'.
        home_path (str): Home directory (see get_sql_server_properties).
        mode (str): Spark save mode.

    Returns:
        str: The fully qualified SQL Server table name.
    """
    url, props = get_sql_server_properties(environment, home_path)
    target = "dbo." + table_name
    props.pop("home_path", None)
    if _dry_run():
        print("DRY_RUN: would write %s columns to %s (%s)" % (len(df.columns), target, environment))
        return target
    df.write.jdbc(url=url, table=target, mode=mode, properties=props)
    return target


def execute_stored_proc_env(proc_name, environment, home_path, params=None):
    """Executes a SQL Server stored procedure through jaydebeapi.

    Args:
        proc_name (str): Procedure name in the dbo schema.
        environment (str): 'dev' or 'prod'.
        home_path (str): Home directory (see get_sql_server_properties).
        params (list): Optional positional parameters.

    Returns:
        bool: True when the call was issued (or skipped in DRY_RUN).
    """
    url, props = get_sql_server_properties(environment, home_path)
    params = params or []
    placeholders = ",".join(["?"] * len(params))
    stmt = "EXEC dbo.%s %s" % (proc_name, placeholders)
    if _dry_run() or jaydebeapi is None:
        print("DRY_RUN: " + stmt + " " + json.dumps([str(p) for p in params]))
        return True
    conn = jaydebeapi.connect(SQL_SERVER_DRIVER, url, [props["user"], props["password"]], MSSQL_JAR)
    try:
        curs = conn.cursor()
        curs.execute(stmt, params)
        curs.close()
    finally:
        conn.close()
    return True


def read_ms_sql_server(spark, query, environment, home_path):
    """Reads the result of a query from SQL Server.

    Args:
        spark (SparkSession): Active session.
        query (str): A SELECT statement; it is wrapped as a derived table.
        environment (str): 'dev' or 'prod'.
        home_path (str): Home directory.

    Returns:
        DataFrame: Query result.
    """
    url, props = get_sql_server_properties(environment, home_path)
    return (
        spark.read.format("jdbc")
        .option("url", url)
        .option("driver", SQL_SERVER_DRIVER)
        .option("dbtable", "(" + query + ") q")
        .option("user", props["user"])
        .option("password", props["password"])
        .load()
    )


def read_oracle_table(spark, table, environment, fetch_size=5000):
    """Reads an Oracle ledger table.

    Args:
        spark (SparkSession): Active session.
        table (str): Oracle owner.table.
        environment (str): 'dev' or 'prod'.
        fetch_size (int): JDBC fetch size.

    Returns:
        DataFrame: Table contents.
    """
    cfg = get_config(environment)
    pwd = get_secret("svc_synth_ledger", cfg["vault_folder"], environment)
    url = "jdbc:oracle:thin:@//%s:1521/LEDGERSVC" % cfg["oracle_host"]
    props = {"user": "svc_synth_ledger", "password": pwd, "driver": ORACLE_DRIVER,
             "fetchsize": str(fetch_size)}
    return spark.read.jdbc(url, table, properties=props)


def get_most_recent_business_date(spark, as_of=None):
    """Returns the latest business date on or before as_of from the stage calendar.

    Args:
        spark (SparkSession): Active session.
        as_of (str): yyyy-mm-dd; defaults to today.

    Returns:
        str: Business date as yyyy-mm-dd.
    """
    as_of = as_of or datetime.date.today().strftime(DEFAULT_DATE_FMT)
    row = (
        spark.table("SYNTH_STAGE.stg_business_calendar")
        .where((F.col("is_business_day") == 1) & (F.col("cal_date") <= F.lit(as_of)))
        .agg(F.max("cal_date").alias("bd"))
        .first()
    )
    if row is None or row["bd"] is None:
        return as_of
    return row["bd"].strftime(DEFAULT_DATE_FMT)


def date_minus_days(date_str, days, fmt=DEFAULT_DATE_FMT):
    """Subtracts days from a date string.

    Args:
        date_str (str): Date in fmt.
        days (int): Days to subtract.
        fmt (str): strftime format.

    Returns:
        str: The shifted date in fmt.
    """
    d = datetime.datetime.strptime(date_str, fmt) - datetime.timedelta(days=days)
    return d.strftime(fmt)


def period_from_date(date_str):
    # 2025-07-27 -> 202507
    return date_str[:4] + date_str[5:7]


def month_end_list(start_period, n_months):
    out = []
    y, m = int(start_period[:4]), int(start_period[4:])
    for _ in range(n_months):
        out.append("%04d%02d" % (y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    return out


def timed(fn):
    def wrapper(*args, **kwargs):
        t0 = time.time()
        res = fn(*args, **kwargs)
        print("%s took %.1fs" % (fn.__name__, time.time() - t0))
        return res
    return wrapper


# ID decryption UDF used by the retention model (selectExpr("default.decrypt(col) as col"))
DECRYPT_UDF_JAR = "hdfs://synthns/user/hive/udfs/synth-crypto-udf-2.1.jar"


def register_decrypt_udf(spark):
    # the permanent default.decrypt was created by the platform team; this re-registers it per session
    # when the metastore copy is missing (happens after DR failover)
    spark.sql("create temporary function decrypt as 'com.synthcorp.hive.udf.DecryptId' using jar '"
              + DECRYPT_UDF_JAR + "'")
    return "decrypt"
