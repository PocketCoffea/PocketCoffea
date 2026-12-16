import os
from pathlib import Path
import pytest
import json

import awkward as ak
import numpy as np
import uproot
from coffea.util import load


@pytest.fixture
def base_path() -> Path:
    """Get the current folder of the test"""
    return Path(__file__).parent


def test_runner_local(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory):
    """Test the runner script"""
    monkeypatch.chdir(base_path / "test_full_configs/test_subsamples/")
    outputdir = tmp_path_factory.mktemp("test_runner")
    status = os.system(f"pocket-coffea run --cfg config_subsamples.py -o {outputdir} --test -lf 1 -lc 1 --chunksize 100")
    assert status == 0
    assert (outputdir / "output_all.coffea").exists()


def test_failed_jobs_tracking(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory):
    """Test that failed jobs are tracked when using --process-separately"""
    monkeypatch.chdir(base_path / "test_full_configs/test_subsamples/")
    outputdir = tmp_path_factory.mktemp("test_failed_jobs")
    
    # Run with process-separately to enable failed job tracking
    # Using --test and limiting files to ensure quick execution
    status = os.system(f"pocket-coffea run --cfg config_subsamples.py -o {outputdir} --test -lf 1 -lc 1 --chunksize 100 --process-separately")
    
    # The test should succeed (status 0 means no Python errors)
    assert status == 0
    
    # Every dataset was processed: one output each, and no list of failed jobs
    # (test_failed_dataset_is_recorded_and_resubmitted has a dataset that fails)
    for dataset in ("TTTo2L2Nu_2018", "DATA_SingleMuon_2018_EraA"):
        assert (outputdir / f"output_{dataset}.coffea").exists()
    assert not (outputdir / "failed_jobs.json").exists()


def test_resubmit_failed_without_process_separately(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory):
    """Test that --resubmit-failed requires --process-separately"""
    monkeypatch.chdir(base_path / "test_full_configs/test_subsamples/")
    outputdir = tmp_path_factory.mktemp("test_resubmit_error")
    
    # Try to use --resubmit-failed without --process-separately
    status = os.system(f"pocket-coffea run --cfg config_subsamples.py -o {outputdir} --test --resubmit-failed 2>/dev/null")
    
    # Should fail (non-zero exit code)
    assert status != 0


def test_resubmit_failed_without_file(base_path: Path, monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory):
    """Test that --resubmit-failed fails when failed_jobs.json doesn't exist"""
    monkeypatch.chdir(base_path / "test_full_configs/test_subsamples/")
    outputdir = tmp_path_factory.mktemp("test_resubmit_no_file")
    
    # Try to use --resubmit-failed without having a failed_jobs.json file
    status = os.system(f"pocket-coffea run --cfg config_subsamples.py -o {outputdir} --test --process-separately --resubmit-failed 2>/dev/null")
    
    # Should fail (non-zero exit code)
    assert status != 0




def test_timeit_worker_count_is_executor_concurrency_not_dataset_count():
    from pocket_coffea.scripts.runner import _executor_worker_count

    assert _executor_worker_count("iterative", {"scaleout": 10}) == 1
    assert _executor_worker_count("futures", {"scaleout": 3}) == 3
    assert _executor_worker_count("iterative", {"scaleout": 1}) == 1


def test_local_timeit_chunksize_mapping_resolves_dataset_sample_and_default():
    from pocket_coffea.scripts.runner import _resolve_local_chunksize

    filesets = {
        "TT_2023": {"metadata": {"sample": "TT"}},
        "DY_2023": {"metadata": {"sample": "DY"}},
        "W_2023": {"metadata": {"sample": "W"}},
    }
    assert _resolve_local_chunksize(
        {"TT_2023": 100_000, "DY": 50_000, "default": 150_000}, filesets
    ) == 150_000


def test_local_timeit_chunksize_mapping_requires_a_fallback():
    from pocket_coffea.scripts.runner import _resolve_local_chunksize

    with pytest.raises(Exception, match="no entry"):
        _resolve_local_chunksize(
            {"other": 100}, {"TT_2023": {"metadata": {"sample": "TT"}}}
        )


# A small analysis of one data sample: no corrections and no weights
OFFLINE_CONFIG = """
import awkward as ak
from pocket_coffea.lib.hist_manager import Axis, HistConf
from pocket_coffea.parameters import defaults
from pocket_coffea.parameters.cuts import passthrough
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.workflows.base import BaseProcessorABC


class JetCounter(BaseProcessorABC):
    def apply_object_preselection(self, variation):
        self.events["JetGood"] = self.events.Jet[self.events.Jet.pt > 30]

    def count_objects(self, variation):
        self.events["nJetGood"] = ak.num(self.events.JetGood)


cfg = Configurator(
    parameters=defaults.get_default_parameters(),
    datasets={"jsons": ["datasets.json"],
              "filter": {"samples": ["DATA"], "samples_exclude": [], "year": ["2018"]}},
    workflow=JetCounter,
    skim=[passthrough],
    preselections=[passthrough],
    categories={"baseline": [passthrough]},
    weights={"common": {"inclusive": [], "bycategory": {}}, "bysample": {}},
    weights_classes=[],
    calibrators=[],
    variations={"weights": {"common": {"inclusive": [], "bycategory": {}}, "bysample": {}}},
    variables={"nJetGood": HistConf([Axis(coll="events", field="nJetGood", bins=5, start=0, stop=5, label="n")])},
    columns={},
)
"""


def _write_data_file(path, nevents):
    jets = ak.zip({k: ak.unflatten(np.full(2 * nevents, 50.0, np.float32), np.full(nevents, 2))
                   for k in ("pt", "eta", "phi", "mass")})
    data = {
        "Jet": jets,
        "run": np.full(nevents, 315252, np.uint32),
        "luminosityBlock": np.ones(nevents, np.uint32),
        "event": np.arange(nevents, dtype=np.uint64),
    }
    with uproot.recreate(path) as f:
        if uproot.__version__.startswith("4."):
            f["Events"] = data
        else:
            f.mktree("Events", data)


def test_failed_dataset_is_recorded_and_resubmitted(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """With --process-separately a dataset that fails is written to failed_jobs.json, the next
    ones are still processed, and --resubmit-failed runs only the failed one. Offline: local
    synthetic files; the first dataset fails because its file is missing."""
    monkeypatch.chdir(tmp_path)
    nevents = {"DATA_A": 30, "DATA_B": 20}
    files = {dataset: tmp_path / f"{dataset}.root" for dataset in nevents}
    _write_data_file(files["DATA_B"], nevents["DATA_B"])
    (tmp_path / "config.py").write_text(OFFLINE_CONFIG)
    (tmp_path / "datasets.json").write_text(json.dumps({
        dataset: {"metadata": {"sample": "DATA", "year": "2018", "isMC": "False", "era": dataset[-1],
                               "primaryDataset": "SingleMuon", "nevents": str(n)},
                  "files": [str(files[dataset])]}
        for dataset, n in nevents.items()}))
    outputs = {dataset: tmp_path / "out" / f"output_{dataset}.coffea" for dataset in nevents}

    command = "pocket-coffea run --cfg config.py -o out --process-separately --ignore-grid-certificate=True"
    assert os.system(command) == 0
    assert json.loads((tmp_path / "out" / "failed_jobs.json").read_text()) == ["DATA_A"]
    assert not outputs["DATA_A"].exists()
    assert load(outputs["DATA_B"])["cutflow"]["baseline"]["DATA_B"]["DATA"]["nominal"] == nevents["DATA_B"]

    # The file is back: only DATA_A runs again
    _write_data_file(files["DATA_A"], nevents["DATA_A"])
    written = outputs["DATA_B"].stat().st_mtime_ns
    assert os.system(f"{command} --resubmit-failed") == 0
    assert load(outputs["DATA_A"])["cutflow"]["baseline"]["DATA_A"]["DATA"]["nominal"] == nevents["DATA_A"]
    assert outputs["DATA_B"].stat().st_mtime_ns == written
