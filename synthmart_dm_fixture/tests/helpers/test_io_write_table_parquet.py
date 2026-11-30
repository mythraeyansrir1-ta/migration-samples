import os

import pytest

pytest.importorskip("pyspark")

from lakeio.io import write_table_from_schema

SCORE_HIST = "SYNTH_MART.mart_score_history"


def _scores(spark):
    return spark.createDataFrame(
        [
            ("C001", "attrition_gbt", 0.81, "2025-07-27"),
            ("C002", "attrition_gbt", 0.12, "2025-07-27"),
            ("C001", "attrition_gbt", 0.77, "2025-06-29"),
        ],
        ["cust_id", "model_nm", "score", "run_date"],
    )


def test_write_parquet_partitioned_by_catalog(spark, tmp_path):
    out = str(tmp_path / "SCORES" / "FD_SCORES_2025-07-27" / "202507.parquet")
    res = write_table_from_schema(_scores(spark), out, SCORE_HIST)
    assert res == out
    # one folder per run_date partition
    parts = sorted(d for d in os.listdir(out) if d.startswith("run_date="))
    assert parts == ["run_date=2025-06-29", "run_date=2025-07-27"]


def test_written_rows_round_trip(spark, tmp_path):
    out = str(tmp_path / "rt.parquet")
    write_table_from_schema(_scores(spark), out, SCORE_HIST)
    # partition discovery turns run_date back into a date, hence the str() below
    back = spark.read.parquet(out)
    rows = sorted((r["cust_id"], str(r["run_date"]), round(r["score"], 2)) for r in back.collect())
    assert rows == [("C001", "2025-06-29", 0.77), ("C001", "2025-07-27", 0.81), ("C002", "2025-07-27", 0.12)]


def test_append_mode_adds_rows(spark, tmp_path):
    out = str(tmp_path / "app.parquet")
    write_table_from_schema(_scores(spark), out, SCORE_HIST)
    write_table_from_schema(_scores(spark).limit(1), out, SCORE_HIST, mode="append")
    assert spark.read.parquet(out).count() == 4
