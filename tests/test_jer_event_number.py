"""The JER smearing must use the event number for every event, also above 2^31.

Filtered samples (e.g. muon-enriched QCD) have event numbers up to 2^32. Offline: the
corrections are a small synthetic correctionlib JSON, the events in-memory arrays.
"""
import gzip
import json

import awkward as ak
import numpy as np
import pytest
from coffea.nanoevents.methods import vector

from pocket_coffea.lib.jets import (
    get_jer_correction_set,
    jet_correction_corrlib,
    msoftdrop_correction,
)

JET_TYPE, SUBJET_TYPE = "AK8PFPuppi", "AK4PFPuppi"
PT, ETA, RHO, JER, JER_SF = 55.0, 0.5, 22.0, 0.1, 1.1
SMALL = [1, 2, 3, 2**31 - 1]
LARGE = [2**31, 3000000001, 3000000002, 3000000003, 2**32 - 2]
METADATA = {"year": "2024", "isMC": True, "era": "C", "nano_version": 15}


def _constant(name, value):
    return {
        "name": name, "version": 1, "inputs": [{"name": "JetEta", "type": "real"}],
        "output": {"name": "factor", "type": "real"}, "data": value,
    }


@pytest.fixture(scope="module")
def calib_params(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("jer") / "jet_jerc.json.gz")
    corrections = [
        _constant(f"MC_L1L2L3Res_{JET_TYPE}", 1.0),
        _constant(f"MC_L1L2L3Res_{SUBJET_TYPE}", 1.0),
        _constant(f"JR_PtResolution_{JET_TYPE}", JER),
        _constant(f"JR_ScaleFactor_{JET_TYPE}", JER_SF),
    ]
    with gzip.open(path, "wt") as f:
        json.dump({"schema_version": 2, "corrections": corrections}, f)
    return {"json_path": path, "jec_mc": "MC", "jer": "JR", "level": "L1L2L3Res"}


def _events(event_numbers):
    """Two identical jets per event, without gen match and without subjets."""
    n = len(event_numbers)
    jets = {
        "pt": [[PT] * 2] * n, "eta": [[ETA] * 2] * n, "phi": [[0.0] * 2] * n, "mass": [[5.0] * 2] * n,
        "rawFactor": [[0.0] * 2] * n, "area": [[2.0] * 2] * n, "msoftdrop": [[5.0] * 2] * n,
    }
    jets["subjets"] = ak.zip({"pt": ak.Array([[[1.0]] * 2] * n)[:, :, :0]})
    return ak.zip(
        {
            "FatJet": ak.zip(jets, with_name="PtEtaPhiMLorentzVector", behavior=vector.behavior, depth_limit=2),
            "Rho": ak.zip({"fixedGridRhoFastjetAll": [RHO] * n}),
            "event": np.array(event_numbers, dtype=np.uint64), "run": [1] * n,
        },
        depth_limit=1,
    )


def _jer_factor(calib_params, events):
    """The smearing factor of the first jet of each event; both jets must have the same."""
    jets = jet_correction_corrlib(
        calib_params=calib_params, variations=["nominal"], events=events, jet_type=JET_TYPE,
        jet_coll_name="FatJet", chunk_metadata=METADATA, nano_version=15, jec_syst=False,
    )
    factor = ak.to_numpy(jets.jer_factor)
    np.testing.assert_array_equal(factor[:, 0], factor[:, 1])
    return factor[:, 0]


def test_event_numbers_above_2_31_get_different_smearing(calib_params):
    factor = _jer_factor(calib_params, _events(SMALL + LARGE))
    assert len(np.unique(factor)) == len(SMALL + LARGE)


def test_also_after_the_softdrop_mass_correction(calib_params):
    """msoftdrop_correction leaves an event_id on the jets, which the JER then uses."""
    events = _events(SMALL + LARGE)
    expected = _jer_factor(calib_params, _events(SMALL + LARGE))
    events["FatJet"] = msoftdrop_correction(
        calib_params=calib_params, variations=["nominal"], events=events, subjet_type=SUBJET_TYPE,
        jet_coll_name="FatJet", chunk_metadata=METADATA, nano_version=15, jec_syst=False,
    )
    assert "event_id" in events.FatJet.fields
    factor = _jer_factor(calib_params, events)
    assert len(np.unique(factor)) == len(SMALL + LARGE)
    np.testing.assert_array_equal(factor, expected)


def test_smearing_below_2_31_is_unchanged(calib_params):
    """The same numbers as with the event number given as a float, as it was before."""
    tags = tuple(f"JR_{name}_{JET_TYPE}" for name in ("PtResolution", "ScaleFactor"))
    node = get_jer_correction_set(calib_params["json_path"], tags)["JERSmear"]
    expected = node.evaluate(PT, ETA, -1.0, RHO, np.array(SMALL, dtype=np.float64), JER, JER_SF)
    np.testing.assert_allclose(_jer_factor(calib_params, _events(SMALL)), expected, rtol=1e-6)
