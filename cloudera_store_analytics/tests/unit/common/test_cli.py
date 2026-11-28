"""Tests for store_analytics.common.cli."""
import argparse
import datetime

import pytest

from store_analytics.common import cli

D = datetime.date


@pytest.fixture
def parser():
    return cli.build_job_arg_parser("test job")


def test_parser_defaults(parser):
    args = parser.parse_args([])
    assert args.run_date is None
    assert args.env is None
    assert args.dry_run is False
    assert args.fail_fast is True
    assert args.param is None
    assert args.step is None and args.feed is None
    assert args.spark_profile is None and args.log_level is None


def test_parser_full_argument_list(parser):
    args = parser.parse_args([
        "--run-date", "20240115", "--env", "prod", "--config-dir", "/opt/cfg", "--dry-run",
        "--start-date", "2024-01-01", "--end-date", "2024-01-14", "--step", "dim_store,dim_product",
        "--feed", "pos_transactions", "--param", "a=1", "--param", "b=x=y", "--spark-profile", "heavy",
        "--log-level", "warn", "--no-fail-fast",
    ])
    assert args.run_date == D(2024, 1, 15)
    assert args.env == "prod"
    assert args.config_dir == "/opt/cfg"
    assert args.dry_run is True
    assert (args.start_date, args.end_date) == (D(2024, 1, 1), D(2024, 1, 14))
    assert cli.split_steps(args.step) == ["dim_store", "dim_product"]
    assert args.param == ["a=1", "b=x=y"]
    assert args.spark_profile == "heavy"
    assert args.log_level == "WARN"
    assert args.fail_fast is False


@pytest.mark.parametrize("argv", [
    ["--run-date", "2024-13-01"],
    ["--run-date", "15/01/2024"],
    ["--env", "uat"],
    ["--log-level", "loud"],
    ["--fail-fast", "--no-fail-fast"],
])
def test_parser_rejects_bad_arguments(parser, argv, capsys):
    with pytest.raises(SystemExit) as excinfo:
        parser.parse_args(argv)
    assert excinfo.value.code == 2
    assert "error" in capsys.readouterr().err


def test_required_run_date():
    strict = cli.build_job_arg_parser("strict", require_run_date=True)
    with pytest.raises(SystemExit):
        strict.parse_args([])
    assert strict.parse_args(["--run-date", "2024-01-15"]).run_date == D(2024, 1, 15)


@pytest.mark.parametrize("value, expected", [
    ("2024-01-15", D(2024, 1, 15)), ("20240115", D(2024, 1, 15)), (" 2024-02-29 ", D(2024, 2, 29)),
    (D(2024, 1, 15), D(2024, 1, 15)), (datetime.datetime(2024, 1, 15, 3, 0), D(2024, 1, 15)),
])
def test_parse_date(value, expected):
    assert cli.parse_date(value) == expected


def test_parse_date_keywords(monkeypatch):
    monkeypatch.setattr(cli, "_utc_today", lambda: D(2024, 3, 1))
    assert cli.parse_date("today") == D(2024, 3, 1)
    assert cli.parse_date("Yesterday") == D(2024, 2, 29)


@pytest.mark.parametrize("value", ["2023-02-29", "2024/01/15", "240115", "", None])
def test_parse_date_errors_are_value_and_argparse_errors(value):
    with pytest.raises(cli.InvalidDateArgument) as excinfo:
        cli.parse_date(value)
    assert isinstance(excinfo.value, ValueError)
    assert isinstance(excinfo.value, argparse.ArgumentTypeError)


def test_resolve_run_date(parser):
    assert cli.resolve_run_date(parser.parse_args(["--run-date", "2024-01-15"])) == D(2024, 1, 15)
    assert cli.resolve_run_date(parser.parse_args([]), today=D(2024, 1, 1)) == D(2023, 12, 31)
    assert cli.resolve_run_date({"run_date": "20240115"}) == D(2024, 1, 15)
    assert cli.resolve_run_date({}, today="2024-03-01") == D(2024, 2, 29)


def test_parse_params():
    assert cli.parse_params(["a=1", " b = x=y ", "c="]) == {"a": "1", "b": "x=y", "c": ""}
    assert cli.parse_params(["a=1", "a=2"]) == {"a": "2"}
    assert cli.parse_params(None) == {}
    for bad in (["novalue"], ["=x"], ["bad key=1"]):
        with pytest.raises(argparse.ArgumentTypeError):
            cli.parse_params(bad)


def test_split_steps():
    assert cli.split_steps("a, b,,a , c") == ["a", "b", "c"]
    assert cli.split_steps(["x", " y "]) == ["x", "y"]
    assert cli.split_steps(None) == []
    assert cli.split_steps("all") == ["all"]


STEPS = ["dim_date", "dim_store", "fact_sales", "price_promo_bridge"]


@pytest.mark.parametrize("value, expected", [
    (None, STEPS),
    ("all", STEPS),
    ("all,-price_promo_bridge", STEPS[:3]),
    ("fact_sales,dim_date", ["dim_date", "fact_sales"]),
    ("-dim_date", STEPS[1:]),
])
def test_expand_steps(value, expected):
    assert cli.expand_steps(value, STEPS) == expected


def test_expand_steps_requested_order_and_unknown():
    assert cli.expand_steps("fact_sales,dim_date", STEPS, keep_requested_order=True) == ["fact_sales", "dim_date"]
    with pytest.raises(ValueError) as excinfo:
        cli.expand_steps("dim_store,dim_widget", STEPS)
    assert "dim_widget" in str(excinfo.value)


def test_validate_date_window():
    assert cli.validate_date_window({}) == (None, None)
    assert cli.validate_date_window({"start_date": "2024-01-01", "end_date": "20240105"}) == \
        (D(2024, 1, 1), D(2024, 1, 5))
    with pytest.raises(ValueError):
        cli.validate_date_window({"start_date": "2024-01-01"})
    with pytest.raises(ValueError):
        cli.validate_date_window({"start_date": "2024-01-05", "end_date": "2024-01-01"})


def test_params_from_args_precedence(parser):
    args = parser.parse_args(["--feed", "clickstream", "--step", "x", "--start-date", "20240101",
                              "--end-date", "20240102", "--param", "feed=returns", "--no-fail-fast"])
    params = cli.params_from_args(args)
    assert params["feed"] == "returns"
    assert params["step"] == "x"
    assert params["start_date"] == "2024-01-01" and params["end_date"] == "2024-01-02"
    assert params["fail_fast"] == "false"


def test_parse_job_args(capsys):
    args = cli.parse_job_args(["--step", "a,b", "--param", "k=v"])
    assert args.steps == ["a", "b"]
    assert args.params["k"] == "v"
    with pytest.raises(SystemExit):
        cli.parse_job_args(["--start-date", "2024-01-05", "--end-date", "2024-01-01"])
    assert "after --end-date" in capsys.readouterr().err
