"""The random smearing of an electron (and of a Run 2 muon without a gen match) must not
depend on how the events are read.

The same events, read as one chunk of 1000 from one file and as two chunks of 500 from
another file with the same content (so another file UUID and other entry ranges), must
give every object the same corrected pT, in the nominal and in the smearing variations.
"""
import os

import awkward as ak
import numpy as np
import pytest
import uproot
from coffea.nanoevents import NanoAODSchema, NanoEventsFactory

from pocket_coffea.lib.calibrators.common.common import ElectronsScaleCalibrator
from pocket_coffea.lib.calibrators.legacy.legacy_calibrators import MuonsRochesterCalibrator
from pocket_coffea.lib.object_random import object_normal
from pocket_coffea.parameters import defaults

N_EVENTS = 1000


@pytest.fixture(scope="module")
def params():
    try:
        return defaults.get_default_parameters()
    except FileNotFoundError as err:
        pytest.skip(f"default parameters need /cvmfs: {err}")


def _jagged(rng, counts, low, high, dtype=np.float32):
    return ak.unflatten(rng.uniform(low, high, counts.sum()).astype(dtype), counts)


def _write_nano(fname, seed=1):
    rng = np.random.default_rng(seed)
    n_ele = rng.integers(0, 4, N_EVENTS)
    n_mu = rng.integers(0, 4, N_EVENTS)
    eta = _jagged(rng, n_ele, -2.4, 2.4)
    branches = {
        "run": np.full(N_EVENTS, 356000, dtype=np.uint32),
        "luminosityBlock": rng.integers(1, 500, N_EVENTS).astype(np.uint32),
        # Event numbers above 2**31, as in real productions
        "event": (np.uint64(3_000_000_000) + np.arange(N_EVENTS, dtype=np.uint64)),
        "genWeight": np.ones(N_EVENTS, dtype=np.float32),
        "Electron": ak.zip({
            "pt": _jagged(rng, n_ele, 15, 150),
            "eta": eta,
            "phi": _jagged(rng, n_ele, -3.14, 3.14),
            "mass": ak.zeros_like(eta),
            "deltaEtaSC": _jagged(rng, n_ele, -0.01, 0.01),
            "r9": _jagged(rng, n_ele, 0.5, 1.0),
            "energyErr": _jagged(rng, n_ele, 0.5, 3.0),
            "seedGain": ak.values_astype(ak.full_like(eta, 12), np.uint8),
            "charge": ak.values_astype(ak.where(_jagged(rng, n_ele, 0, 1) > 0.5, 1, -1), np.int32),
        }),
        "Muon": ak.zip({
            "pt": _jagged(rng, n_mu, 15, 150),
            "eta": _jagged(rng, n_mu, -2.4, 2.4),
            "phi": _jagged(rng, n_mu, -3.14, 3.14),
            "mass": ak.values_astype(ak.full_like(_jagged(rng, n_mu, 0, 1), 0.1057), np.float32),
            "charge": ak.values_astype(ak.where(_jagged(rng, n_mu, 0, 1) > 0.5, 1, -1), np.int32),
            "nTrackerLayers": ak.values_astype(_jagged(rng, n_mu, 8, 17), np.int32),
            # No gen match: the Rochester correction draws a random number for every muon
            "genPartIdx": ak.values_astype(ak.full_like(_jagged(rng, n_mu, 0, 1), -1), np.int32),
        }),
        "GenPart": ak.zip({
            "pt": ak.Array([[10.0]] * N_EVENTS),
            "eta": ak.Array([[0.0]] * N_EVENTS),
            "phi": ak.Array([[0.0]] * N_EVENTS),
            "mass": ak.Array([[0.0]] * N_EVENTS),
            "pdgId": ak.values_astype(ak.Array([[21]] * N_EVENTS), np.int32),
            "status": ak.values_astype(ak.Array([[1]] * N_EVENTS), np.int32),
            "statusFlags": ak.values_astype(ak.Array([[0]] * N_EVENTS), np.int32),
            "genPartIdxMother": ak.values_astype(ak.Array([[-1]] * N_EVENTS), np.int32),
        }),
    }
    with uproot.recreate(fname) as f:
        f["Events"] = branches


def _read(fname, start, stop, year):
    with uproot.open(fname) as f:
        uuid = str(f.file.uuid)
    metadata = {"dataset": "D", "filename": fname, "fileuuid": uuid,
                "entrystart": start, "entrystop": stop,
                "year": year, "isMC": True}
    return NanoEventsFactory.from_root(
        fname, treepath="Events", entry_start=start, entry_stop=stop,
        schemaclass=NanoAODSchema, metadata=metadata,
    ).events()


def _calibrated(calibrator_cls, params, events, variations, fields):
    cal = calibrator_cls(params, events.metadata, do_variations=True)
    assert cal.enabled
    cal.initialize(events)
    out = {}
    for variation in variations:
        result = cal.calibrate(events, {}, variation)
        for field in fields:
            out[(variation, field)] = result[field]
    return out


@pytest.fixture(scope="module")
def two_files(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("smearing")
    file_a, file_b = str(tmp / "a.root"), str(tmp / "b.root")
    _write_nano(file_a)
    _write_nano(file_b)
    with uproot.open(file_a) as fa, uproot.open(file_b) as fb:
        assert fa.file.uuid != fb.file.uuid
    return file_a, file_b


def _assert_chunking_invariant(calibrator_cls, params, two_files, year, variations, fields):
    file_a, file_b = two_files
    full = _calibrated(calibrator_cls, params, _read(file_a, 0, N_EVENTS, year), variations, fields)
    half = N_EVENTS // 2
    first = _calibrated(calibrator_cls, params, _read(file_b, 0, half, year), variations, fields)
    second = _calibrated(calibrator_cls, params, _read(file_b, half, N_EVENTS, year), variations, fields)
    for key, value in full.items():
        joined = ak.concatenate([first[key], second[key]])
        np.testing.assert_array_equal(
            ak.to_numpy(ak.flatten(value)), ak.to_numpy(ak.flatten(joined)),
            err_msg=f"{key} changes with the chunking",
        )


def test_electron_smearing_does_not_depend_on_chunk(params, two_files):
    year = "2022_preEE"
    egm_file = params.lepton_scale_factors.electron_sf.scale_and_smearing.correctionlib_config[year].file
    if not os.path.exists(egm_file):
        pytest.skip(f"{egm_file} not available")
    variations = ["nominal", "ele_smearUp", "ele_smearDown"]
    fields = ["Electron.pt", "Electron.energyErr"]
    _assert_chunking_invariant(ElectronsScaleCalibrator, params, two_files, year, variations, fields)

    # The smearing is applied at all (the comparison above is not trivially true)
    events = _read(two_files[0], 0, N_EVENTS, year)
    nominal = _calibrated(ElectronsScaleCalibrator, params, events, ["nominal"], ["Electron.pt"])
    assert not np.allclose(ak.flatten(nominal[("nominal", "Electron.pt")]),
                           ak.flatten(events.Electron.pt))


def test_rochester_smearing_does_not_depend_on_chunk(params, two_files):
    year = "2018"
    variations = ["nominal", "muon_roccorUp", "muon_roccorDown"]
    _assert_chunking_invariant(MuonsRochesterCalibrator, params, two_files, year, variations, ["Muon.pt"])


def test_object_normal_depends_on_event_and_stream():
    event = np.array([3_000_000_001, 3_000_000_002], dtype=np.uint64)
    lumi = np.array([7, 7])
    eta = ak.Array([[0.5], [0.5]])
    phi = ak.Array([[1.0], [1.0]])
    ele = object_normal(event, lumi, eta, phi, stream="electron_smearing")
    mu = object_normal(event, lumi, eta, phi, stream="muon_rochester")
    # Event numbers above 2**31 still change the number
    assert ele[0] != ele[1]
    # Two corrections do not share numbers
    assert not np.any(ele == mu)
    # The same object always gets the same number
    np.testing.assert_array_equal(ele, object_normal(event, lumi, eta, phi, stream="electron_smearing"))
