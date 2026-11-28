"""Tests for store_analytics.features.seasonality."""
import datetime

import pytest

from store_analytics.features import seasonality as s

D = datetime.date


# ---------------------------------------------------------------------------------------------
# pure python
# ---------------------------------------------------------------------------------------------
def test_fourier_terms_shape_and_values():
    terms = s.fourier_terms(13, k=3)
    assert len(terms) == 6
    # week 13 of 52 is a quarter turn for the first harmonic
    assert terms[0] == pytest.approx(1.0)
    assert terms[1] == pytest.approx(0.0, abs=1e-12)
    # second harmonic: half turn
    assert terms[2] == pytest.approx(0.0, abs=1e-12)
    assert terms[3] == pytest.approx(-1.0)
    for i in range(0, 6, 2):
        assert terms[i] ** 2 + terms[i + 1] ** 2 == pytest.approx(1.0)


def test_fourier_terms_periodic_and_names():
    assert s.fourier_terms(1, k=2) == pytest.approx(s.fourier_terms(53, k=2))
    assert s.fourier_term_names(2) == ["fourier_sin_1", "fourier_cos_1", "fourier_sin_2", "fourier_cos_2"]


@pytest.mark.parametrize("bad", [0, -1, None])
def test_fourier_terms_rejects_bad_k(bad):
    with pytest.raises(ValueError):
        s.fourier_terms(10, k=bad)


def test_fourier_terms_rejects_missing_week():
    with pytest.raises(ValueError):
        s.fourier_terms(None)
    with pytest.raises(ValueError):
        s.fourier_terms(float("nan"))


def test_fiscal_week_of_year_folds_week_53():
    assert s.fiscal_week_of_year(D(2024, 1, 15)) == 51
    # FY2023 is a 53-week year; its last week (2024-01-28 .. 2024-02-03) folds into 52
    assert s.fiscal_week_of_year(D(2024, 2, 1)) == 52
    assert s.fiscal_week_of_year(D(2024, 2, 1), fold_week_53=False) == 53
    assert s.fiscal_week_of_year(D(2024, 2, 4)) == 1


def test_week_mapping_rows_cover_range_on_sundays():
    rows = s.week_mapping_rows(D(2024, 1, 10), D(2024, 2, 10))
    assert rows[0] == (D(2024, 1, 7), 50, 2023)
    assert all(r[0].weekday() == 6 for r in rows)
    assert rows[-1][0] == D(2024, 2, 4)
    assert rows[-1][1:] == (1, 2024)


def test_shrink_and_clamp():
    assert s.shrink_index(2.0, 1) == pytest.approx(1.5)
    assert s.shrink_index(2.0, 3) == pytest.approx(1.75)
    assert s.shrink_index(None, 3) == 1.0
    assert s.shrink_index(50.0, 100) == s.MAX_INDEX
    assert s.clamp_index(0.0) == s.MIN_INDEX
    assert s.clamp_index(float("nan")) == 1.0


def test_smooth_indices_wraps_year_end():
    indices = dict((w, 1.0) for w in range(1, 53))
    indices[52] = 4.0
    smoothed = s.smooth_indices(indices, window=3)
    assert smoothed[1] == pytest.approx(2.0)   # neighbours 52, 1, 2
    assert smoothed[51] == pytest.approx(2.0)
    assert smoothed[26] == pytest.approx(1.0)
    with pytest.raises(ValueError):
        s.smooth_indices(indices, window=2)


def test_normalize_classify_peaks():
    indices = {1: 0.5, 2: 1.0, 3: 1.5}
    assert s.normalize_indices(indices) == pytest.approx({1: 0.5, 2: 1.0, 3: 1.5})
    assert s.normalize_indices({1: 2.0, 2: 2.0}) == {1: 1.0, 2: 1.0}
    assert s.classify_seasonality(indices) == "STRONG"
    assert s.classify_seasonality({1: 0.9, 2: 1.2}) == "MODERATE"
    assert s.classify_seasonality({1: 1.0, 2: 1.05}) == "FLAT"
    assert s.peak_weeks({1: 1.0, 2: 3.0, 3: 3.0, 4: 0.5}, top_n=2) == [2, 3]


def test_seasonal_naive_forecast():
    history = list(range(1, 105))  # two seasons
    assert s.seasonal_naive_forecast(history, 3) == [53.0, 54.0, 55.0]
    assert s.seasonal_naive_forecast([4, 5], 2, season_length=52) == [5.0, 5.0]
    assert s.seasonal_naive_forecast([], 2) == [0.0, 0.0]


# ---------------------------------------------------------------------------------------------
# Spark
# ---------------------------------------------------------------------------------------------
def test_fourier_columns_match_python(spark):
    df = spark.createDataFrame([(13,), (40,)], "woy int")
    rows = df.select("woy", *s.fourier_columns("woy", k=2)).orderBy("woy").collect()
    for row in rows:
        expected = s.fourier_terms(row["woy"], k=2)
        actual = [row[name] for name in s.fourier_term_names(2)]
        assert actual == pytest.approx(expected)


def test_add_fiscal_week_of_year(spark):
    df = spark.createDataFrame([("2024-01-14", 1), ("2024-01-28", 2), ("2024-02-04", 3)], "wk string, v int")
    out = dict((r["wk"], r["fiscal_week_of_year"]) for r in s.add_fiscal_week_of_year(df, "wk").collect())
    assert out == {"2024-01-14": 51, "2024-01-28": 52, "2024-02-04": 1}


def _weekly_rows(category, years, peak_week_value):
    """Weekly rows over ``years`` fiscal years; fiscal week 47 (Thanksgiving) is the peak."""
    rows = []
    start = D(2021, 1, 31)  # FY2021 week 1
    for offset in range(52 * years):
        week = start + datetime.timedelta(days=7 * offset)
        woy = s.fiscal_week_of_year(week)
        rows.append((category, week, float(peak_week_value if woy == 43 else 10.0)))
    return rows


def test_compute_seasonality_indices_detects_peak_week(spark):
    rows = _weekly_rows("C1010", 3, 40.0) + _weekly_rows("C2010", 3, 10.0)
    df = spark.createDataFrame(rows, "category_cd string, week_start_dt date, units double")
    out = s.compute_seasonality_indices(df, ["category_cd"], "week_start_dt", "units", years=3)
    result = dict(((r["category_cd"], r["fiscal_week_of_year"]), (r["seasonality_index"], r["years_observed"]))
                  for r in out.collect())
    assert set(out.columns) >= {"category_cd", "fiscal_week_of_year", "week_of_year", "seasonality_index",
                                "years_observed"}
    peak_index, observed = result[("C1010", 43)]
    group_avg = (51 * 10.0 + 40.0) / 52
    raw = 40.0 / group_avg
    assert observed == 3
    assert peak_index == pytest.approx(1 + (raw - 1) * 3 / 4.0)
    assert result[("C1010", 10)][0] < 1.0
    assert result[("C2010", 43)][0] == pytest.approx(1.0)


def test_compute_seasonality_flat_for_short_history_and_empty_input(spark):
    rows = [("C3010", D(2024, 1, 7) + datetime.timedelta(days=7 * i), 5.0 + i) for i in range(5)]
    df = spark.createDataFrame(rows, "category_cd string, week_start_dt date, units double")
    out = s.compute_seasonality_indices(df, ["category_cd"], "week_start_dt", "units", years=3)
    assert set(r["seasonality_index"] for r in out.collect()) == {1.0}

    empty = spark.createDataFrame([], "category_cd string, week_start_dt date, units double")
    assert s.compute_seasonality_indices(empty, ["category_cd"], "week_start_dt", "units").count() == 0


def test_compute_seasonality_respects_as_of_window(spark):
    rows = _weekly_rows("C1010", 4, 40.0)
    df = spark.createDataFrame(rows, "category_cd string, week_start_dt date, units double")
    out = s.compute_seasonality_indices(df, ["category_cd"], "week_start_dt", "units", years=1,
                                        as_of=D(2022, 1, 23))
    observed = set(r["years_observed"] for r in out.collect())
    assert observed == {1}
    assert out.count() == 52
