import pytest

from synthmart.common.cli import build_parser


def test_defaults_and_flags():
    args = build_parser("Build things.\nMore text").parse_args(["--run-date", "2024-03-31", "--dry-run"])
    assert args.run_date == "2024-03-31"
    assert args.dry_run is True
    assert args.env == "dev"
    assert args.batch_id is None


def test_description_uses_first_docstring_line():
    assert build_parser("First line.\nSecond line.").description == "First line."


def test_invalid_run_date_exits():
    with pytest.raises(SystemExit):
        build_parser().parse_args(["--run-date", "31/03/2024"])


def test_env_is_restricted():
    with pytest.raises(SystemExit):
        build_parser().parse_args(["--env", "staging"])
    assert build_parser().parse_args(["--env", "prod"]).env == "prod"


def test_default_run_date_is_iso():
    value = build_parser().parse_args([]).run_date
    assert len(value) == 10 and value[4] == "-" and value[7] == "-"
