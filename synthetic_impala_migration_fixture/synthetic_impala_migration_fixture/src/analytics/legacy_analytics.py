from pyspark.sql import functions as F
def small_control_summary(df):
    rows=df.select('control_id','expected_count').collect()
    return {r.control_id:r.expected_count for r in rows}
