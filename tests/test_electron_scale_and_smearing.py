"""What ElectronsScaleCalibrator does to the electron pT, on synthetic electrons and with the
EGM correction files. Offline, but the files need /cvmfs."""
import os

import awkward as ak
import numpy as np
import pytest
import uproot
from coffea.nanoevents import NanoAODSchema, NanoEventsFactory

from pocket_coffea.lib.calibrators.common.common import ElectronsScaleCalibrator
from pocket_coffea.parameters import defaults

N_EVENTS = 2000
# A run of each data-taking period, in the range of its correction file
RUNS = {"2018_v15": 316000, "2022_postEE": 360000, "2023_postBPix": 370000}


@pytest.fixture(scope="module")
def params():
    try:
        return defaults.get_default_parameters()
    except FileNotFoundError as err:
        pytest.skip(f"default parameters need /cvmfs: {err}")


@pytest.fixture(params=RUNS)
def year(request, params):
    egm_file = params.lepton_scale_factors.electron_sf.scale_and_smearing.correctionlib_config[request.param].file
    if not os.path.exists(egm_file):
        pytest.skip(f"{egm_file} not available")
    return request.param


def write_nano(path, run):
    rng = np.random.default_rng(1)
    counts = rng.integers(0, 4, N_EVENTS)

    def branch(low, high):
        return ak.unflatten(rng.uniform(low, high, counts.sum()).astype(np.float32), counts)

    pt = branch(20, 100)
    with uproot.recreate(path) as f:
        f["Events"] = {
            "run": np.full(N_EVENTS, run, dtype=np.uint32),
            "luminosityBlock": np.ones(N_EVENTS, dtype=np.uint32),
            "event": np.arange(N_EVENTS, dtype=np.uint64),
            "Electron": ak.zip({
                "pt": pt, "eta": branch(-2.4, 2.4), "phi": branch(-3.1, 3.1), "mass": ak.zeros_like(pt),
                "deltaEtaSC": branch(-0.01, 0.01), "r9": branch(0.5, 1.0), "energyErr": branch(0.5, 3.0),
                "seedGain": ak.values_astype(ak.full_like(pt, 12), np.uint8),
                "charge": ak.values_astype(ak.full_like(pt, 1), np.int32),
            }),
        }


def calibrated_pt(params, year, isMC, tmp_path):
    """{"original": pT before the calibration, variation: calibrated pT}, as flat arrays."""
    path = str(tmp_path / "nano.root")
    write_nano(path, RUNS[year])
    metadata = {"year": year, "isMC": isMC, "dataset": "D", "filename": path, "fileuuid": "0" * 32,
                "entrystart": 0, "entrystop": N_EVENTS}
    events = NanoEventsFactory.from_root(path, treepath="Events", schemaclass=NanoAODSchema, metadata=metadata).events()

    calibrator = ElectronsScaleCalibrator(params, metadata, do_variations=True)
    calibrator.initialize(events)
    result = {"original": ak.to_numpy(ak.flatten(events.Electron.pt))}
    for variation in ["nominal"] + calibrator.variations:
        result[variation] = ak.to_numpy(ak.flatten(calibrator.calibrate(events, {}, variation)["Electron.pt"]))
    return result


def test_data_scale_changes_every_electron(params, year, tmp_path):
    pt = calibrated_pt(params, year, isMC=False, tmp_path=tmp_path)
    assert set(pt) == {"original", "nominal"}
    assert np.all(pt["nominal"] != pt["original"])
    np.testing.assert_allclose(pt["nominal"], pt["original"], rtol=0.1)


def test_simulation_is_smeared(params, year, tmp_path):
    pt = calibrated_pt(params, year, isMC=True, tmp_path=tmp_path)
    assert set(pt) == {"original", "nominal", "ele_scaleUp", "ele_scaleDown", "ele_smearUp", "ele_smearDown"}
    assert np.all(pt["nominal"] != pt["original"])
    # The smearing moves single electrons, not the average
    assert np.mean(pt["nominal"] / pt["original"]) == pytest.approx(1, abs=2e-3)
    # The larger smearing is further from the original pT, the smaller one closer
    shift = {v: np.abs(pt[v] - pt["original"]) for v in ("nominal", "ele_smearUp", "ele_smearDown")}
    assert np.all(shift["ele_smearUp"] >= shift["nominal"])
    assert np.all(shift["nominal"] >= shift["ele_smearDown"])


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="The scale variations are built on the pT before the smearing, "
                          "see section 6.2 of issue #521")
def test_simulation_scale_variations_bracket_the_nominal(params, year, tmp_path):
    pt = calibrated_pt(params, year, isMC=True, tmp_path=tmp_path)
    assert np.all(pt["ele_scaleUp"] > pt["nominal"])
    assert np.all(pt["ele_scaleDown"] < pt["nominal"])
