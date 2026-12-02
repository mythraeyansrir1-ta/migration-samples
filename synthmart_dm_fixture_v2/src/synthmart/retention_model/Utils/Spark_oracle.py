import os

from lakeio.vault import get_secret

# Oracle customer mirror (CUSTSVC). Same four tables as synth_core.customer / customer_account / account / product_hier
ORACLE_URL = "jdbc:oracle:thin:@//ora-cust-prod.synthcorp.invalid:1521/CUSTSVC"
ORACLE_USER = "SVC_SYNTH_RETAIN"
# DR copy, used during the 2024 failover test
# ORACLE_URL = "jdbc:oracle:thin:@//ora-cust-dr.synthcorp.invalid:1521/CUSTSVC"


def get_oracle_reader(spark):
    """Returns a DataFrameReader pointed at the Oracle mirror. Callers add option("dbtable", "( SELECT ... ) alias_q").

    Args:
        spark (SparkSession): active session

    Returns:
        DataFrameReader
    """
    username = os.getenv("USERNAME", ORACLE_USER)
    dl_environment = os.getenv("DL_ENVIRONMENT", "dev")
    password = get_secret(username, folder="ora", dl_environment=dl_environment, api_key_env_variable="WORKBENCH_VAULT_KEY")

    reader = spark.read.format("jdbc") \
        .option("url", ORACLE_URL) \
        .option("driver", "oracle.jdbc.OracleDriver") \
        .option("user", username) \
        .option("password", password) \
        .option("fetchsize", "10000")

    return reader
