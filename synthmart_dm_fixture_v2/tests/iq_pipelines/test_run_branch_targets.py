# IQ_BranchTargets extract was planned for Q3 (SM-415) and never built.
# The test stays so it starts running as soon as the module lands.
import pytest

pytest.importorskip("pyspark")
bt = pytest.importorskip("synthmart.iq_pipelines.run_branch_targets")


def test_main_exists():
    assert callable(bt.main)


def test_iq_table_name():
    assert bt.IQ_TABLE == "IQ_BranchTargets"
