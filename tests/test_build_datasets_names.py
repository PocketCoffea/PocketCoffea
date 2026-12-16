"""The datasets that build-datasets makes from the entries of one definition."""
import json

import numpy as np
import pytest
import uproot

from pocket_coffea.utils import dataset as dataset_module
from pocket_coffea.utils.dataset import Dataset, build_datasets


def local_entry(tmp_path, filename, nevents, **metadata):
    path = str(tmp_path / filename)
    with uproot.recreate(path) as f:
        f["Events"] = {"event": np.arange(nevents)}
    return {"local_files": [path], "metadata": {"year": "2018", **metadata}}


def definition(tmp_path, files):
    return {"sample": "S", "json_output": str(tmp_path / "datasets.json"), "files": files}


@pytest.mark.parametrize("is_mc", [False, "False", "false"])
def test_each_data_era_is_a_dataset(tmp_path, is_mc):
    files = [local_entry(tmp_path, "a.root", 10, isMC=is_mc, era="A"),
             local_entry(tmp_path, "b.root", 20, isMC=is_mc, era="B")]
    cfg = str(tmp_path / "definitions.json")
    with open(cfg, "w") as f:
        json.dump({"DATA_SingleMuon": definition(tmp_path, files)}, f)

    build_datasets(cfg, parallelize=1)

    with open(tmp_path / "datasets.json") as f:
        built = json.load(f)
    assert {name: (ds["metadata"]["era"], ds["metadata"]["nevents"]) for name, ds in built.items()} == {
        "DATA_SingleMuon_2018_EraA": ("A", "10"),
        "DATA_SingleMuon_2018_EraB": ("B", "20"),
    }


@pytest.mark.parametrize("is_mc", [True, "True"])
def test_simulation_has_no_era_in_the_name(tmp_path, is_mc):
    files = [local_entry(tmp_path, "a.root", 10, isMC=is_mc, part="ext1"),
             local_entry(tmp_path, "b.root", 20, isMC=is_mc)]
    dataset = Dataset("TT", definition(tmp_path, files))
    assert set(dataset.sample_dict_concrete) == {"TT_ext1_2018", "TT_2018"}


def test_entries_with_the_same_name_are_refused_before_any_query(tmp_path, monkeypatch):
    def no_query(*args, **kwargs):
        raise AssertionError("queried before the names were checked")

    monkeypatch.setattr(dataset_module, "Sample", no_query)
    files = [{"das_names": [f"/TT/ext{i}/NANOAODSIM"], "metadata": {"year": "2018", "isMC": True}} for i in range(2)]
    with pytest.raises(ValueError, match="TT_2018"):
        Dataset("TT", definition(tmp_path, files))


@pytest.mark.parametrize("is_mc, parent", [("False", "/S/R/MINIAOD"), ("True", "/S/R/MINIAODSIM")])
def test_parent_format_follows_ismc(monkeypatch, is_mc, parent):
    sample = dataset_module.Sample.__new__(dataset_module.Sample)
    sample.is_local = False
    sample.das_names = ["/S/R/NANO"]
    sample.metadata = {"isMC": is_mc}
    sample.parentslist = []
    monkeypatch.setattr(dataset_module.json, "load", lambda _: [{"parent": [{"name": parent}]}])
    monkeypatch.setattr(dataset_module.os, "popen", lambda _: None)
    assert sample.get_parentlist() == [parent]
