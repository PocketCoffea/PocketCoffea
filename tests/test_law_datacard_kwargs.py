import inspect
from types import SimpleNamespace

import pytest

pytest.importorskip("law")

from pocket_coffea.law_tasks.tasks.datacard import datacard_kwargs  # noqa: E402
from pocket_coffea.utils.stat.combine import Datacard  # noqa: E402


def test_stat_config_suffix_is_passed_as_bin_suffix():
    kwargs = datacard_kwargs(SimpleNamespace(mcstat=False, bin_prefix="ch", suffix="run3"))
    assert kwargs == {"mcstat": False, "bin_prefix": "ch", "bin_suffix": "run3"}
    assert datacard_kwargs(SimpleNamespace(bin_suffix="run2"))["bin_suffix"] == "run2"


def test_datacard_kwargs_are_datacard_arguments():
    every = SimpleNamespace(data_processes=None, mcstat=True, bins_edges=None, bin_prefix="a", bin_suffix="b", suffix="c")
    assert set(datacard_kwargs(every)) <= set(inspect.signature(Datacard.__init__).parameters)
