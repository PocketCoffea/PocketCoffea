"""The package does not use names that its dependencies, or Python, have deprecated."""
import pathlib
import sys
import types
import warnings

import hist
import numpy as np
import pytest

import pocket_coffea
from pocket_coffea.executors import executors_lxplus
from pocket_coffea.utils.histogram import rebin_hist
from pocket_coffea.utils.plot_utils import Shape


@pytest.fixture
def warnings_are_errors():
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        yield


def test_no_invalid_escape_sequence():
    """A SyntaxWarning from Python 3.12 on, planned to become a SyntaxError."""
    found = []
    for path in sorted(pathlib.Path(pocket_coffea.__file__).parent.rglob("*.py")):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            compile(path.read_text(), str(path), "exec")
        found += [f"{path}:{w.lineno}: {w.message}" for w in caught if "invalid escape" in str(w.message)]
    assert not found, "\n".join(found)


@pytest.mark.parametrize("storage", [hist.storage.Weight(), hist.storage.Double()])
def test_rebin_hist(warnings_are_errors, storage):
    h = hist.Hist(hist.axis.Regular(4, 0, 4, name="x"), storage=storage)
    h.fill([0.5, 1.5, 2.5, 3.5, 3.5])
    rebinned = rebin_hist([0, 2, 4], {"s": {"d": h}})["s"]["d"]
    assert rebinned.storage_type is type(storage)
    np.testing.assert_array_equal(rebinned.values(), [2, 3])
    np.testing.assert_array_equal(rebinned.variances(), [2, 3])


def test_shape_fills_missing_variations(warnings_are_errors):
    def histogram(variations):
        h = hist.Hist(hist.axis.StrCategory(["SR"], name="cat"), hist.axis.StrCategory(variations, name="variation"),
                      hist.axis.Regular(2, 0, 2, name="x"), storage=hist.storage.Weight())
        for variation in variations:
            h.fill(cat="SR", variation=variation, x=[0.5, 1.5, 1.5])
        return h

    shape = Shape.__new__(Shape)
    shape.h_dict = {"A": histogram(["nominal", "jesUp"]), "B": histogram(["nominal"])}
    shape.sample_is_MC = {"A": True, "B": True}
    shape.replace_missing_variations()

    filled = shape.h_dict["B"]
    assert filled.storage_type is hist.storage.Weight
    np.testing.assert_array_equal(filled[{"cat": "SR", "variation": "jesUp"}].values(), [1, 2])


def test_dask_lxplus_cluster_arguments(monkeypatch, tmp_path):
    """dask-jobqueue renamed job_extra and env_extra, and will remove the old names."""
    arguments = {}

    class Cluster:
        def __init__(self, **kwargs):
            arguments.update(kwargs)

        def adapt(self, **kwargs):
            pass

    class Client:
        def __init__(self, cluster):
            pass

        def wait_for_workers(self, n):
            pass

    dask = types.ModuleType("dask")
    dask.config = types.ModuleType("dask.config")
    monkeypatch.setitem(sys.modules, "dask", dask)
    monkeypatch.setitem(sys.modules, "dask.config", dask.config)
    monkeypatch.setitem(sys.modules, "distributed", types.SimpleNamespace(Client=Client))
    monkeypatch.setitem(sys.modules, "dask_lxplus", types.SimpleNamespace(CernCluster=Cluster))
    monkeypatch.setattr(executors_lxplus, "setup_dask", lambda config: None)
    monkeypatch.setattr(executors_lxplus, "check_port", lambda port: True)
    monkeypatch.setattr(executors_lxplus, "get_worker_env", lambda *args: ["export A=1"])
    monkeypatch.setattr(executors_lxplus.socket, "gethostname", lambda: "lxplus900.cern.ch")

    factory = executors_lxplus.DaskExecutorFactory.__new__(executors_lxplus.DaskExecutorFactory)
    factory.outputdir = str(tmp_path)
    factory.x509_path = "proxy"
    factory.setup_proxyfile = lambda: None
    factory.run_options = {"cores-per-worker": 1, "mem-per-worker": "2GB", "disk-per-worker": "2GB",
                           "worker-image": "image", "death-timeout": 60, "queue": "espresso",
                           "adaptive": False, "scaleout": 2}
    factory.setup()

    assert not {"job_extra", "env_extra"} & set(arguments)
    assert arguments["job_script_prologue"] == ["export A=1"]
    assert arguments["job_extra_directives"]["+JobFlavour"] == '"espresso"'
