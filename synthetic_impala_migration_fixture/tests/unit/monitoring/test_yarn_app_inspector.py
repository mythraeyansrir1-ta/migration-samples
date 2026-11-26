import os

from synthmart.monitoring import yarn_app_inspector as y


def _apps(fixtures_dir):
    with open(os.path.join(fixtures_dir, "monitoring", "yarn_application_list.txt")) as fh:
        return y.parse_app_list(fh.read())


def test_parse_skips_header_lines(fixtures_dir):
    apps = _apps(fixtures_dir)
    assert len(apps) == 4
    assert apps[0]["application_id"] == "application_1711843200000_0101"
    assert apps[0]["state"] == "RUNNING"
    assert apps[1]["tracking_url"] == "N/A"


def test_ours_and_duplicates(fixtures_dir):
    mine = y.ours(_apps(fixtures_dir))
    assert [a["application_id"][-4:] for a in mine] == ["0101", "0102", "0104"]
    assert y.duplicates(mine) == ["application_1711843200000_0102"]


def test_commands_are_built_not_run():
    assert y.fetch() == "yarn application -list -appStates RUNNING,ACCEPTED"
    assert y.kill_cmd("application_1_2") == ["yarn", "application", "-kill", "application_1_2"]
