"""`process_extra_before_skim` runs for every chunk, also for the chunks that
`workflow_options["skim_skip_existing"]` skips when a skim is resubmitted.

Offline: synthetic NanoAOD written with uproot. The default parameters need /cvmfs.
"""
import json
import os

import awkward as ak
import numpy as np
import pytest
import uproot
from coffea import processor
from coffea.nanoevents import NanoAODSchema

from pocket_coffea.lib.cut_functions import get_nObj_min
from pocket_coffea.lib.weights.common import common_weights
from pocket_coffea.parameters import defaults
from pocket_coffea.parameters.cuts import passthrough
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.workflows.base import BaseProcessorABC

DATASET = "TT_2018"
NEVENTS = 1000
CHUNKSIZE = 250


class PreSkimSums(BaseProcessorABC):
    """Takes sums over all the events before the skim, as for PDF or scale weights."""

    def process_extra_before_skim(self):
        self.output["preskim_sumw"] = {self._dataset: float(ak.sum(self.events.genWeight))}
        self.output["preskim_nevents"] = {self._dataset: len(self.events)}

    def apply_object_preselection(self, variation):
        self.events["JetGood"] = self.events.Jet[self.events.Jet.pt > 30]

    def count_objects(self, variation):
        self.events["nJetGood"] = ak.num(self.events.JetGood)


@pytest.fixture
def dataset(tmp_path):
    rng = np.random.default_rng(1)
    njet = rng.integers(0, 4, NEVENTS)
    jets = {name: ak.unflatten(rng.uniform(low, high, njet.sum()).astype(np.float32), njet)
            for name, (low, high) in {"pt": (15, 200), "eta": (-2.4, 2.4),
                                      "phi": (-3.1, 3.1), "mass": (5, 20)}.items()}
    genweight = rng.uniform(0.5, 1.5, NEVENTS).astype(np.float32)
    path = tmp_path / "tt.root"
    with uproot.recreate(path) as f:
        f["Events"] = {"Jet": ak.zip(jets), "genWeight": genweight,
                       "run": np.ones(NEVENTS, np.uint32),
                       "luminosityBlock": np.ones(NEVENTS, np.uint32),
                       "event": np.arange(NEVENTS, dtype=np.uint64)}
    definition = tmp_path / "input.json"
    definition.write_text(json.dumps({DATASET: {
        "metadata": {"sample": "TT", "year": "2018", "isMC": "True", "xsec": "1.0",
                     "nevents": str(NEVENTS)},
        "files": [str(path)],
    }}))
    return {"json": str(definition), "sumw": float(genweight.sum(dtype=np.float64))}


def run_skim(dataset, skimdir, skim_mode, skip_existing):
    cfg = Configurator(
        parameters=defaults.get_default_parameters(),
        datasets={"jsons": [dataset["json"]],
                  "filter": {"samples": ["TT"], "samples_exclude": [], "year": ["2018"]}},
        workflow=PreSkimSums,
        workflow_options={"skim_mode": skim_mode, "skim_skip_existing": skip_existing},
        skim=[get_nObj_min(1, minpt=20.0, coll="Jet")],
        save_skimmed_files=str(skimdir),
        preselections=[get_nObj_min(1, coll="JetGood")],
        categories={"baseline": [passthrough]},
        weights={"common": {"inclusive": ["genWeight"], "bycategory": {}}, "bysample": {}},
        weights_classes=common_weights,
        calibrators=[],
        variations={"weights": {"common": {"inclusive": [], "bycategory": {}}, "bysample": {}}},
        variables={},
        columns={},
    )
    cfg.load()
    runner = processor.Runner(executor=processor.IterativeExecutor(status=False),
                              chunksize=CHUNKSIZE, schema=NanoAODSchema, format="root")
    return runner(cfg.filesets, treename="Events", processor_instance=cfg.processor_instance)


@pytest.mark.parametrize("skim_mode", ["skim", "presel_any_variation"])
def test_hook_runs_for_the_chunks_already_skimmed(dataset, tmp_path, skim_mode):
    skimdir = tmp_path / "skim"
    first = run_skim(dataset, skimdir, skim_mode, skip_existing=False)
    files = sorted(first["skimmed_files"][DATASET])
    assert len(files) == NEVENTS // CHUNKSIZE
    assert first["preskim_sumw"][DATASET] == pytest.approx(dataset["sumw"], rel=1e-6)

    # Resubmit with one chunk missing: it is processed, the other three are skipped
    os.remove(files[0])
    kept = {path: os.stat(path).st_mtime_ns for path in files[1:]}
    second = run_skim(dataset, skimdir, skim_mode, skip_existing=True)

    assert {path: os.stat(path).st_mtime_ns for path in files[1:]} == kept
    assert sorted(second["skimmed_files"][DATASET]) == files
    assert second["preskim_nevents"][DATASET] == NEVENTS
    assert second["preskim_sumw"][DATASET] == pytest.approx(first["preskim_sumw"][DATASET], rel=1e-9)
    assert second["cutflow"]["skim"] == first["cutflow"]["skim"]
