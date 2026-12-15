"""Protected customer ids (was crypto_utils.py in the core-banking feed repo).

In prod the core-banking extracts (raw_customer_master, raw_rm_assignment) carry cust_id encrypted at source:
base64(iv + AES-256-CBC(cust_id)), PKCS7 padding, a fresh IV per row - the same customer gets a different token
every day, so ids must be decrypted BEFORE any dedup, join or partitioning on cust_id. Dev and UAT extracts arrive
in clear (config `ids_encrypted`).

Two ways to decrypt, same result:
  * on the cluster: the platform team's Hive UDF synth_decrypt_id (synth-crypto-udf jar). It reads the AES key
    from the Hadoop credential store (jceks keystore on HDFS, alias `ids_key_alias`) - the key never reaches
    this code. spark.sql / selectExpr use id_expr().
  * on the local docker image (no jar, no keystore): the python fallback below, with the key derived from the
    vault passphrase (sha256), through a python UDF.
"""
import base64
import hashlib
import os

from Crypto.Cipher import AES
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from lakeio import get_config, get_secret

DECRYPT_UDF = "synth_decrypt_id"
DECRYPT_UDF_CLASS = "com.synthcorp.hive.udf.DecryptId"
DECRYPT_UDF_JAR = "hdfs://synthns/user/hive/udfs/synth-crypto-udf-2.1.jar"
KEY_VAULT_USER = "synth_ids_key"
_BLOCK = 16
_STATE = {"registered": False}


def ids_encrypted(environment=None):
    """True where the extracts carry encrypted cust_id (prod)."""
    if os.getenv("SYNTH_IDS_ENCRYPTED") in ("0", "1"):
        return os.getenv("SYNTH_IDS_ENCRYPTED") == "1"
    return bool(get_config(environment).get("ids_encrypted", False))


def register_decrypt_udf(spark, environment=None):
    """Registers synth_decrypt_id on the session; the UDF finds its key through the credential provider."""
    if _STATE["registered"]:
        return DECRYPT_UDF
    cfg = get_config(environment)
    spark.conf.set("hadoop.security.credential.provider.path", cfg["credential_provider"])
    spark.conf.set("synth.crypto.key.alias", cfg["ids_key_alias"])
    spark.sql("create temporary function " + DECRYPT_UDF + " as '" + DECRYPT_UDF_CLASS + "' using jar '"
              + DECRYPT_UDF_JAR + "'")
    _STATE["registered"] = True
    return DECRYPT_UDF


def id_expr(col_name, environment=None):
    """SQL expression for an id column as it must be used: decrypted where the extracts are encrypted."""
    if ids_encrypted(environment):
        return "%s(%s)" % (DECRYPT_UDF, col_name)
    return col_name


# -------------------- python fallback (local docker, tests) --------------------
def load_id_key(environment=None):
    """The AES-256 key: sha256 of the passphrase kept in the vault under synth_ids_key."""
    cfg = get_config(environment)
    passphrase = get_secret(KEY_VAULT_USER, cfg["vault_folder"], cfg["environment"])
    return hashlib.sha256(passphrase.encode("utf-8")).digest()


def encrypt_value(value, key, iv=None):
    """base64(iv + AES-256-CBC(value)) - what core banking sends. Used by tests and the replay tool."""
    if value is None:
        return None
    iv = iv or os.urandom(_BLOCK)
    data = value.encode("utf-8")
    pad = _BLOCK - len(data) % _BLOCK
    token = AES.new(key, AES.MODE_CBC, iv).encrypt(data + bytes([pad]) * pad)
    return base64.b64encode(iv + token).decode("ascii")


def decrypt_value(token, key):
    """Inverse of encrypt_value; None stays None, a token that does not decrypt raises ValueError."""
    if token is None:
        return None
    raw = base64.b64decode(token)
    if len(raw) < 2 * _BLOCK or len(raw) % _BLOCK:
        raise ValueError("not an encrypted id: %r" % token[:12])
    plain = AES.new(key, AES.MODE_CBC, raw[:_BLOCK]).decrypt(raw[_BLOCK:])
    pad = plain[-1]
    if pad < 1 or pad > _BLOCK or plain[-pad:] != bytes([pad]) * pad:
        raise ValueError("bad padding for id token %r" % token[:12])
    return plain[:-pad].decode("utf-8")


def decrypt_ids(df, cols, key):
    """Decrypts the given id columns in place with the python fallback (same names, same column order)."""
    dec = F.udf(lambda t: decrypt_value(t, key), StringType())
    names = list(df.columns)
    return df.select(*[dec(F.col(c)).alias(c) if c in cols else F.col(c) for c in names])


def prepare(spark, environment=None):
    """Makes id_expr() usable on this session: registers the Hive UDF, or - where the jar cannot be loaded
    (local docker) - registers the python fallback under the same name."""
    if not ids_encrypted(environment):
        return None
    try:
        return register_decrypt_udf(spark, environment)
    except Exception as e:
        print("synth_decrypt_id not available (%s); using the python fallback" % str(e)[:200])
        key = load_id_key(environment)
        spark.udf.register(DECRYPT_UDF, lambda t: decrypt_value(t, key), StringType())
        _STATE["registered"] = True
        return DECRYPT_UDF
