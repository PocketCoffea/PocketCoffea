"""Closure of the skim: an analysis run on a skim gives the yields of the analysis run on its input.

Offline: synthetic NanoAOD written with uproot, coffea's iterative executor, no EOS and no
proxy. The default parameters need /cvmfs.

The synthetic dataset has four files:
  tt_1, tt_3  ordinary files, most events pass the skim (a jet above 20 GeV)
  tt_2        no event passes the skim: its chunks write no skimmed file
  tt_4        two events pass the skim, with opposite weights: the chunk's surviving weights
              sum to zero, so its skimRescaleGenWeight is 0
The normalisation of the skim then depends on the pre-skim totals that
save_skimed_dataset_definition stores in the dataset definition.
"""
import json
import logging
import os

import awkward as ak
import numpy as np
import pytest
import uproot
from coffea import processor
from coffea.nanoevents import NanoAODSchema

from pocket_coffea.lib.cut_functions import get_nObj_min
from pocket_coffea.lib.hist_manager import Axis, HistConf
from pocket_coffea.lib.weights.common import common_weights
from pocket_coffea.parameters import defaults
from pocket_coffea.parameters.cuts import passthrough
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.utils.skim import save_skimed_dataset_definition
from pocket_coffea.workflows.base import BaseProcessorABC

XSEC = 88.29
GENW = 72.57
DATASET = "TT_2018"
CATEGORIES = ("baseline", "2j")
# event numbers of each file start here, so that a skimmed file can be traced to its input
EVENT_OFFSET = {1: 100_000, 2: 200_000, 3: 300_000, 4: 400_000}


class JetCounter(BaseProcessorABC):
    def apply_object_preselection(self, variation):
        self.events["JetGood"] = self.events.Jet[self.events.Jet.pt > 30]

    def count_objects(self, variation):
        self.events["nJetGood"] = ak.num(self.events.JetGood)


def random_jets(rng, n, ptmax):
    njet = rng.integers(0, 6, n)
    return {k: ak.unflatten(rng.uniform(lo, hi, njet.sum()).astype(np.float32), njet)
            for k, (lo, hi) in {"pt": (15, ptmax), "eta": (-2.4, 2.4), "phi": (-3.1, 3.1), "mass": (5, 20)}.items()}


def write_nano(path, jets, genw, event_offset):
    n = len(genw)
    with uproot.recreate(path) as f:
        f["Events"] = {"Jet": ak.zip(jets), "genWeight": genw.astype(np.float32),
                       "run": np.ones(n, np.uint32), "luminosityBlock": np.ones(n, np.uint32),
                       "event": np.arange(event_offset, event_offset + n, dtype=np.uint64)}


def dataset_json(path, files, nevents):
    meta = {"sample": "TT", "year": "2018", "isMC": "True", "xsec": str(XSEC), "nevents": str(nevents)}
    with open(path, "w") as f:
        json.dump({DATASET: {"metadata": meta, "files": [str(p) for p in files]}}, f)
    return str(path)


def run(dataset, chunksize=1000, genweight="genWeight", skimdir=None, workflow_options=None):
    cfg = Configurator(
        parameters=defaults.get_default_parameters(),
        datasets={"jsons": [dataset], "filter": {"samples": ["TT"], "samples_exclude": [], "year": ["2018"]}},
        workflow=JetCounter,
        workflow_options=workflow_options or {},
        skim=[get_nObj_min(1, minpt=20.0, coll="Jet")],
        save_skimmed_files=skimdir,
        preselections=[passthrough],
        categories={"baseline": [passthrough], "2j": [get_nObj_min(2, coll="JetGood")]},
        weights={"common": {"inclusive": [genweight, "lumi", "XS"], "bycategory": {}}, "bysample": {}},
        weights_classes=common_weights,
        calibrators=[],
        variations={"weights": {"common": {"inclusive": [], "bycategory": {}}, "bysample": {}}},
        variables={"nJetGood": HistConf([Axis(coll="events", field="nJetGood", bins=8, start=0, stop=8, label="n")])},
        columns={},
    )
    cfg.load()
    runner = processor.Runner(executor=processor.IterativeExecutor(status=False), chunksize=chunksize,
                              schema=NanoAODSchema, format="root")
    return runner(cfg.filesets, treename="Events", processor_instance=cfg.processor_instance)


def yields(out):
    """Sum of weights and of squared weights per category, flow bins included."""
    result = {}
    for cat in CATEGORIES:
        h = out["variables"]["nJetGood"]["TT"][DATASET][{"cat": cat, "variation": "nominal"}].sum(flow=True)
        result[cat] = (h.value, h.variance)
    return result


def assert_same_yields(found, expected):
    for cat in CATEGORIES:
        assert found[cat] == pytest.approx(expected[cat], rel=1e-6), cat


def skim_files_by_input(definition):
    """{input file number: [skimmed files]}, from the event numbers in each skimmed file."""
    by_input = {}
    for path in definition[DATASET]["files"]:
        first_event = int(uproot.open(path)["Events"]["event"].array(entry_stop=1)[0])
        by_input.setdefault(first_event // 100_000, []).append(path)
    return by_input


@pytest.fixture(scope="module")
def sample(tmp_path_factory):
    d = tmp_path_factory.mktemp("skim_closure")
    rng = np.random.default_rng(1)

    def signed(n):
        return np.where(rng.random(n) < 0.3, -GENW, GENW)

    contents = {1: (random_jets(rng, 5000, 200.0), signed(5000)),
                2: (random_jets(rng, 3000, 19.0), signed(3000))}   # every jet below the skim threshold
    contents[3] = (random_jets(rng, 4000, 200.0), signed(4000))
    # tt_4: only the first two events pass the skim, with opposite weights;
    # the first has two jets above 30 GeV, so the 2j category does not cancel
    n4 = 1000
    pt4 = [[50.0, 40.0], [60.0]] + [[16.0]] * (n4 - 2)
    jets4 = {"pt": pt4}
    jets4.update({k: [[v] * len(pts) for pts in pt4] for k, v in (("eta", 0.5), ("phi", 1.0), ("mass", 10.0))})
    jets4 = {k: ak.values_astype(ak.Array(v), np.float32) for k, v in jets4.items()}
    contents[4] = (jets4, np.concatenate([[GENW, -GENW], signed(n4 - 2)]))

    files = []
    for i, (jets, genw) in contents.items():
        path = d / f"tt_{i}.root"
        write_nano(path, jets, genw, EVENT_OFFSET[i])
        files.append(path)
    nevents = sum(len(genw) for _, genw in contents.values())
    return {"dir": d, "files": files, "json": dataset_json(d / "input.json", files, nevents)}


@pytest.fixture(scope="module")
def skimmed(sample):
    """Skim the input once; return the skim job's output and the skimmed dataset definition."""
    out = run(sample["json"], skimdir=str(sample["dir"] / "skim"))
    path = str(sample["dir"] / "skimmed.json")
    save_skimed_dataset_definition(out, path)
    with open(path) as f:
        definition = json.load(f)
    return {"out": out, "json": path, "definition": definition}


def test_the_synthetic_skim_has_the_intended_corner_cases(skimmed):
    by_input = skim_files_by_input(skimmed["definition"])
    assert sorted(by_input) == [1, 3, 4], "tt_2 must write no skimmed file"
    rescale = uproot.open(by_input[4][0])["Events"]["skimRescaleGenWeight"].array(library="np")
    assert len(rescale) == 2 and np.all(rescale == 0)
    meta = skimmed["definition"][DATASET]["metadata"]
    assert meta["isSkim"] == "True"
    assert "sum_genweights" in meta and "sum_signOf_genweights" in meta


@pytest.mark.parametrize("genweight", ["genWeight", "signOf_genWeight"])
def test_analysis_on_a_skim_gives_the_yields_of_the_input(sample, skimmed, genweight):
    direct = run(sample["json"], genweight=genweight)
    # another chunk size, so that the chunks of the skim are not those of the input
    on_skim = run(skimmed["json"], chunksize=700, genweight=genweight)
    assert_same_yields(yields(on_skim), yields(direct))
    assert on_skim["sum_genweights"][DATASET] == pytest.approx(direct["sum_genweights"][DATASET], rel=1e-6)


def test_skim_rerun_with_skim_skip_existing_gives_the_same_skim(sample, skimmed):
    skimdir = sample["dir"] / "skim"
    files = sorted(skimmed["definition"][DATASET]["files"])
    mtimes = {path: os.stat(path).st_mtime_ns for path in files}

    rerun = run(sample["json"], skimdir=str(skimdir), workflow_options={"skim_skip_existing": True})

    # every skimmed file was found and kept, none was written again
    assert sorted(rerun["skimmed_files"][DATASET]) == files
    assert {path: os.stat(path).st_mtime_ns for path in files} == mtimes
    for key in ("sum_genweights", "sum_signOf_genweights", "sum_genweights_skimmed"):
        assert rerun[key][DATASET] == pytest.approx(skimmed["out"][key][DATASET], rel=1e-6), key
    assert rerun["cutflow"]["skim"][DATASET] == skimmed["out"]["cutflow"]["skim"][DATASET]
    assert sorted(zip(rerun["skimmed_files"][DATASET], rerun["nskimmed_events"][DATASET])) == \
        sorted(zip(skimmed["out"]["skimmed_files"][DATASET], skimmed["out"]["nskimmed_events"][DATASET]))

    path = str(sample["dir"] / "skimmed_rerun.json")
    save_skimed_dataset_definition(rerun, path)
    with open(path) as f:
        definition = json.load(f)
    definition[DATASET]["files"].sort()
    expected = json.loads(json.dumps(skimmed["definition"]))
    expected[DATASET]["files"].sort()
    assert definition == expected


@pytest.mark.xfail(strict=True, reason="BUG-002 (b): without the stored totals the sum is rebuilt from the "
                                        "skimmed chunks only, and nothing warns")
def test_skim_definition_without_stored_totals_warns_or_closes(sample, skimmed, caplog):
    definition = json.loads(json.dumps(skimmed["definition"]))
    for key in ("sum_genweights", "sum_signOf_genweights"):
        del definition[DATASET]["metadata"][key]
    path = str(sample["dir"] / "skimmed_without_totals.json")
    with open(path, "w") as f:
        json.dump(definition, f)

    direct = run(sample["json"])
    with caplog.at_level(logging.WARNING):
        on_skim = run(path, chunksize=700)
    warned = any(record.levelno >= logging.WARNING and DATASET in record.getMessage() for record in caplog.records)
    found = yields(on_skim)
    closes = all(found[cat] == pytest.approx(yields(direct)[cat], rel=1e-6) for cat in CATEGORIES)
    assert warned or closes


@pytest.mark.xfail(strict=True, reason="BUG-001: the stored pre-skim sum of the whole dataset replaces the sum "
                                        "of the part processed")
def test_part_of_a_skim_is_normalised_to_its_own_input(sample, skimmed):
    """Processing only the skimmed files of tt_1 must give the analysis of tt_1 alone."""
    part = json.loads(json.dumps(skimmed["definition"]))
    part[DATASET]["files"] = skim_files_by_input(skimmed["definition"])[1]
    path = str(sample["dir"] / "skimmed_part.json")
    with open(path, "w") as f:
        json.dump(part, f)
    tt_1 = sample["files"][0]
    direct = run(dataset_json(sample["dir"] / "input_tt_1.json", [tt_1], 5000))
    assert_same_yields(yields(run(path)), yields(direct))
