import os


def _dry_run():
    return os.getenv("DRY_RUN", "1") != "0"


def copy_last_partition(spark, src_tbl, tgt_tbl, partition_column="business_date", mode="overwrite"):
    """Copies the newest partition of src_tbl into tgt_tbl."""
    last = spark.sql("SELECT max(%s) AS p FROM %s" % (partition_column, src_tbl)).first()["p"]
    print("copy_last_partition: %s[%s=%s] -> %s (%s)" % (src_tbl, partition_column, last, tgt_tbl, mode))
    if _dry_run():
        return last
    df = spark.table(src_tbl).where("%s = '%s'" % (partition_column, last))
    df.write.insertInto(tgt_tbl, overwrite=(mode == "overwrite"))
    return last


def copy_table_and_data(spark, src_tbl, tgt_tbl, location=None):
    """CREATE TABLE tgt LIKE src and copy every partition."""
    print("copy_table_and_data: %s -> %s (location=%s)" % (src_tbl, tgt_tbl, location))
    if _dry_run():
        return tgt_tbl
    spark.sql("CREATE TABLE IF NOT EXISTS %s LIKE %s" % (tgt_tbl, src_tbl))
    spark.table(src_tbl).write.insertInto(tgt_tbl, overwrite=True)
    return tgt_tbl
