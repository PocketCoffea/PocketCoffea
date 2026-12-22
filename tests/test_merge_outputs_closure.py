"""Closure tests of merge-outputs: merging job outputs must give the output of one run.

Small synthetic NanoAOD files are written with uproot and processed with the iterative
executor, offline. One run over all the files is the reference; job outputs of parts of
the files, merged in each way merge-outputs offers, must reproduce it: histograms with
their variances and flow bins, sumw, sumw2, cutflow and sum_genweights (TST-018).
"""
import json
import os

import awkward as ak
import cloudpickle
import numpy as np
import pytest
import uproot
import yaml
from coffea import processor
from coffea.nanoevents import NanoAODSchema
from coffea.util import load, save

from pocket_coffea.lib.cut_functions import get_nObj_min
from pocket_coffea.lib.hist_manager import Axis, HistConf
from pocket_coffea.lib.weights.common import common_weights
from pocket_coffea.parameters import defaults
from pocket_coffea.parameters.cuts import passthrough
from pocket_coffea.scripts.merge_outputs import merge_outputs
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.workflows.base import BaseProcessorABC

XSEC = 88.29
CATEGORIES = ("baseline", "2j")


class JetCounter(BaseProcessorABC):
    def apply_object_preselection(self, variation):
        self.events["JetGood"] = self.events.Jet[self.events.Jet.pt > 30]

    def count_objects(self, variation):
        self.events["nJetGood"] = ak.num(self.events.JetGood)


def write_nano(path, n, rng):
    njet = rng.integers(0, 6, n)
    jets = ak.zip({k: ak.unflatten(rng.uniform(lo, hi, njet.sum()).astype(np.float32), njet)
                   for k, (lo, hi) in {"pt": (15, 200), "eta": (-2.4, 2.4),
                                       "phi": (-3.1, 3.1), "mass": (5, 20)}.items()})
    genw = (np.where(rng.random(n) < 0.3, -1.0, 1.0) * 72.57).astype(np.float32)
    with uproot.recreate(path) as f:
        f["Events"] = {"Jet": jets, "genWeight": genw, "run": np.ones(n, np.uint32),
                       "luminosityBlock": np.ones(n, np.uint32), "event": np.arange(n, dtype=np.uint64)}


def dataset_json(path, datasets):
    """datasets: {dataset name: [files]}; every dataset is sample TT of 2018."""
    definition = {
        name: {"metadata": {"sample": "TT", "year": "2018", "isMC": "True", "xsec": str(XSEC),
                            "nevents": "0"},
               "files": [str(f) for f in files]}
        for name, files in datasets.items()
    }
    with open(path, "w") as f:
        json.dump(definition, f)
    return str(path)


def run(dataset, postprocess=True):
    cfg = Configurator(
        parameters=defaults.get_default_parameters(),
        datasets={"jsons": [dataset], "filter": {"samples": ["TT"], "samples_exclude": [], "year": ["2018"]}},
        workflow=JetCounter,
        skim=[get_nObj_min(1, minpt=20.0, coll="Jet")],
        preselections=[passthrough],
        categories={"baseline": [passthrough], "2j": [get_nObj_min(2, coll="JetGood")]},
        weights={"common": {"inclusive": ["genWeight", "lumi", "XS"], "bycategory": {}}, "bysample": {}},
        weights_classes=common_weights,
        calibrators=[],
        variations={"weights": {"common": {"inclusive": [], "bycategory": {}}, "bysample": {}}},
        variables={"nJetGood": HistConf([Axis(coll="events", field="nJetGood", bins=8, start=0, stop=8, label="n")])},
        columns={},
    )
    cfg.do_postprocessing = postprocess
    cfg.load()
    runner = processor.Runner(executor=processor.IterativeExecutor(status=False), chunksize=1000,
                              schema=NanoAODSchema, format="root")
    return runner(cfg.filesets, treename="Events", processor_instance=cfg.processor_instance), cfg


def assert_same_output(out, ref, datasets=("TT_2018",)):
    for ds in datasets:
        for cat in CATEGORIES:
            h = out["variables"]["nJetGood"]["TT"][ds][{"cat": cat}]
            h_ref = ref["variables"]["nJetGood"]["TT"][ds][{"cat": cat}]
            np.testing.assert_allclose(h.values(flow=True), h_ref.values(flow=True), rtol=1e-6)
            np.testing.assert_allclose(h.variances(flow=True), h_ref.variances(flow=True), rtol=1e-6)
            for key in ("sumw", "sumw2"):
                assert out[key][cat][ds]["TT"]["nominal"] == pytest.approx(
                    ref[key][cat][ds]["TT"]["nominal"], rel=1e-6), (key, cat, ds)
        for step in ("initial", "skim", "presel"):
            assert out["cutflow"][step][ds] == ref["cutflow"][step][ds], (step, ds)
        for cat in CATEGORIES:
            assert out["cutflow"][cat][ds]["TT"] == ref["cutflow"][cat][ds]["TT"], (cat, ds)
        assert out["sum_genweights"][ds] == pytest.approx(ref["sum_genweights"][ds], rel=1e-6)


@pytest.fixture(scope="module")
def jobs(tmp_path_factory):
    """Three NanoAOD files, one postprocessed run over all of them, the saved
    configurator, and three raw job outputs (one file each) as a manual-job
    executor writes them."""
    d = tmp_path_factory.mktemp("merge")
    rng = np.random.default_rng(7)
    files = []
    for i, n in enumerate((3000, 2000, 2500)):
        path = d / f"tt_{i}.root"
        write_nano(path, n, rng)
        files.append(path)
    direct, cfg = run(dataset_json(d / "all.json", {"TT_2018": files}))
    config_pkl = str(d / "configurator.pkl")
    with open(config_pkl, "wb") as f:
        cloudpickle.dump(cfg, f)
    outputs = []
    for i, path in enumerate(files):
        out, _ = run(dataset_json(d / f"job_{i}.json", {"TT_2018": [path]}), postprocess=False)
        outputs.append(str(d / f"output_job_{i}.coffea"))
        save(out, outputs[-1])
    return dict(dir=d, files=files, direct=direct, config_pkl=config_pkl, outputs=outputs)


@pytest.mark.parametrize("reduction", [1, 2, 5])
def test_explicit_job_outputs_with_cfg_give_one_run(jobs, tmp_path, reduction):
    merged_file = str(tmp_path / "merged.coffea")
    merge_outputs(jobs["outputs"], merged_file, configurator=jobs["config_pkl"], force=True,
                  N_reduction=reduction, max_mem_gb=1000)
    assert_same_output(load(merged_file), jobs["direct"])


def test_explicit_job_outputs_without_cfg_are_not_postprocessed(jobs, tmp_path):
    # Without -cfg the merge assumes postprocessed inputs: the histograms stay raw.
    merged_file = str(tmp_path / "merged.coffea")
    merge_outputs(jobs["outputs"], merged_file, force=True, max_mem_gb=1000)
    merged = load(merged_file)
    raw_sum = sum(load(f)["variables"]["nJetGood"]["TT"]["TT_2018"].sum(flow=True).value
                  for f in jobs["outputs"])
    assert merged["variables"]["nJetGood"]["TT"]["TT_2018"].sum(flow=True).value == pytest.approx(raw_sum)
    direct = jobs["direct"]["variables"]["nJetGood"]["TT"]["TT_2018"].sum(flow=True).value
    assert raw_sum != pytest.approx(direct)


def write_jobs_config(jobs, tmp_path, outputs):
    job_dir = tmp_path / "jobs"
    output_dir = tmp_path / "output"
    job_dir.mkdir()
    output_dir.mkdir()
    config = {
        "job_name": "closure",
        "job_dir": str(job_dir),
        "output_dir": str(output_dir),
        "split_by_category": False,
        "config_pkl_total": jobs["config_pkl"],
        "jobs_list": {f"job_{i}": {"filesets": {"TT_2018": {"metadata": {"sample": "TT"}}},
                                   "output_file": out}
                      for i, out in enumerate(outputs)},
    }
    with open(job_dir / "jobs_config.yaml", "w") as f:
        yaml.dump(config, f)
    return str(job_dir), str(output_dir)


def test_jobs_config_merge_gives_one_run(jobs, tmp_path):
    job_dir, output_dir = write_jobs_config(jobs, tmp_path, jobs["outputs"])
    # The directory is accepted in place of the yaml file; the output goes to output_dir.
    merge_outputs([], None, jobs_config=job_dir, max_mem_gb=1000)
    assert_same_output(load(os.path.join(output_dir, "output_merged.coffea")), jobs["direct"])


def test_jobs_config_merge_with_a_missing_output(jobs, tmp_path):
    missing = str(tmp_path / "output_job_9.coffea")
    job_dir, output_dir = write_jobs_config(jobs, tmp_path, jobs["outputs"] + [missing])
    merged_file = os.path.join(output_dir, "output_merged.coffea")

    with pytest.raises(SystemExit) as exc:
        merge_outputs([], None, jobs_config=job_dir, max_mem_gb=1000)
    assert exc.value.code == 1
    assert not os.path.exists(merged_file)

    # --skip-check merges the outputs that exist; here they cover every file.
    merge_outputs([], None, jobs_config=job_dir, max_mem_gb=1000, skip_check=True)
    assert_same_output(load(merged_file), jobs["direct"])


def test_jobs_config_exclude_samples_drops_their_jobs(jobs, tmp_path):
    job_dir, _ = write_jobs_config(jobs, tmp_path, jobs["outputs"])
    with pytest.raises(SystemExit):  # every job holds TT: nothing left to merge
        merge_outputs([], None, jobs_config=job_dir, max_mem_gb=1000, exclude_samples=["TT"])


def test_replace_swaps_one_dataset_and_keeps_the_others(jobs, tmp_path):
    d = jobs["dir"]
    f0, f1, f2 = jobs["files"]
    # Base: two datasets; TTb_2018 is then reprocessed on another file.
    base, _ = run(dataset_json(tmp_path / "base.json", {"TT_2018": [f0], "TTb_2018": [f1]}), postprocess=False)
    incoming, _ = run(dataset_json(tmp_path / "inc.json", {"TTb_2018": [f2]}), postprocess=False)
    base_file, incoming_file = str(tmp_path / "base.coffea"), str(tmp_path / "incoming.coffea")
    save(base, base_file)
    save(incoming, incoming_file)

    merged_file = str(tmp_path / "merged.coffea")
    merge_outputs([base_file, incoming_file], merged_file, replace=True, force=True, max_mem_gb=1000)
    merged = load(merged_file)

    assert_same_output(merged, base, datasets=("TT_2018",))
    assert_same_output(merged, incoming, datasets=("TTb_2018",))  # replaced, not summed
    # Raw outputs: datasets_metadata is only filled by the postprocessing.
    assert set(merged["cutflow"]["initial"]) == {"TT_2018", "TTb_2018"}


def test_postprocessed_outputs_of_different_datasets_merge_unchanged(jobs, tmp_path):
    # The usual use without -cfg: per-dataset outputs, already postprocessed.
    f0, f1, _ = jobs["files"]
    a, _ = run(dataset_json(tmp_path / "a.json", {"TT_2018": [f0]}))
    b, _ = run(dataset_json(tmp_path / "b.json", {"TTb_2018": [f1]}))
    save(a, str(tmp_path / "a.coffea"))
    save(b, str(tmp_path / "b.coffea"))
    merged_file = str(tmp_path / "merged.coffea")
    merge_outputs([str(tmp_path / "a.coffea"), str(tmp_path / "b.coffea")], merged_file,
                  force=True, max_mem_gb=1000)
    merged = load(merged_file)
    assert_same_output(merged, a, datasets=("TT_2018",))
    assert_same_output(merged, b, datasets=("TTb_2018",))
