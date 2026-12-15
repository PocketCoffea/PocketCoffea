"""A NanoAOD file whose Events tree has 0 entries must not fail the processing.

CMS sometimes publishes such files (e.g. PromptReco data, some MC). Their Events
tree can have only a few branches (no genWeight, PV, ...), so the processor must
stop before it reads any branch.
"""
from types import SimpleNamespace

import awkward as ak
import numpy as np
import pytest
import uproot
from coffea import processor
from coffea.nanoevents import NanoAODSchema

from pocket_coffea.workflows.base import BaseProcessorABC


class _Processor(BaseProcessorABC):
    def apply_object_preselection(self, variation):
        raise AssertionError("must not be called for an empty chunk")

    def count_objects(self, variation):
        raise AssertionError("must not be called for an empty chunk")


def _make_processor(fileset):
    # Skip __init__: it needs a full Configurator. process() returns before it
    # uses anything else for an empty chunk.
    proc = _Processor.__new__(_Processor)
    proc.cfg = SimpleNamespace(filesets=fileset, has_subsamples={"S": False},
                               save_skimmed_files=False)
    proc.workflow_options = {}
    proc.params = {}
    # Skim cut on a branch that the empty files do not have, as get_nPVgood does
    proc._skim = [SimpleNamespace(id="nPV", get_mask=lambda events, **kw: events.PV.npvsGood > 0)]
    proc.output_format = {
        "sum_genweights": {}, "sum_signOf_genweights": {},
        "cutflow": {"initial": {}, "skim": {}}, "processing_time": {},
    }
    proc.postprocess = lambda accumulator: accumulator
    return proc


@pytest.mark.parametrize("is_mc,is_skim", [(True, False), (True, True), (False, False)])
def test_empty_events_tree(tmp_path, is_mc, is_skim):
    fname = str(tmp_path / "empty_nano.root")
    with uproot.recreate(fname) as f:
        # Only bookkeeping branches, as in the real empty files
        f["Events"] = {"run": np.array([], dtype=np.uint32),
                       "luminosityBlock": np.array([], dtype=np.uint32),
                       "event": np.array([], dtype=np.uint64)}

    meta = {"sample": "S", "year": "2023_preBPix", "isMC": str(is_mc), "nano_version": 12}
    meta.update({"xsec": "1.0"} if is_mc else {"era": "C"})
    if is_skim:
        meta["isSkim"] = "True"
    fileset = {"D": {"files": [fname], "metadata": meta}}

    run = processor.Runner(executor=processor.IterativeExecutor(),
                           schema=NanoAODSchema, metadata_cache={})
    out = run(fileset, treename="Events", processor_instance=_make_processor(fileset))

    assert out["cutflow"]["initial"]["D"] == 0
    assert out["cutflow"]["skim"]["D"] == 0
    assert "D" in out["processing_time"]
    if is_mc:
        assert out["sum_genweights"]["D"] == 0.
        assert out["sum_signOf_genweights"]["D"] == 0.
        # The types of a chunk with events (float32 genWeight in NanoAOD), so that
        # merge-outputs does not see a type mismatch between job outputs
        genweight = ak.Array(np.ones(3, dtype=np.float32))
        rescale = np.ones(3)  # skimRescaleGenWeight
        expected = ak.sum(rescale * genweight) if is_skim else ak.sum(genweight)
        assert type(out["sum_genweights"]["D"]) is type(expected)
        assert type(out["sum_signOf_genweights"]["D"]) is type(ak.sum(np.sign(genweight)))
    else:
        assert out["sum_genweights"] == {}
