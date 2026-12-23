"""The MET calibrator reuses the nominal terms in the variation passes that do not change their inputs.

Offline: synthetic events, no correction files.
"""

import awkward as ak
import numpy as np
import pytest
from omegaconf import OmegaConf

from pocket_coffea.lib.calibrators.calibrator import Calibrator
from pocket_coffea.lib.calibrators.calibrators_manager import CalibratorsManager
from pocket_coffea.lib.calibrators.common import common
from pocket_coffea.lib.calibrators.common.common import JetsCalibrator, METCalibrator
from pocket_coffea.lib.jets import JET_SORTIDX_FIELD

YEAR = "2024"
N_EVENTS = 200
AK4 = ["AK4PFPuppi_JES_TotalUp", "AK4PFPuppi_JES_TotalDown"]
AK8 = ["AK8PFPuppi_JES_TotalUp", "AK8PFPuppi_JES_TotalDown"]


def make_jets(rng):
    counts = rng.integers(0, 6, N_EVENTS)
    n = counts.sum()
    raw_factor = rng.uniform(0.0, 0.3, n)
    pt = rng.uniform(10.0, 200.0, n)
    fields = {
        "pt": pt,
        "mass": pt / 10,
        "eta": rng.uniform(-5, 5, n),
        "phi": rng.uniform(-np.pi, np.pi, n),
        "rawFactor": raw_factor,
        "pt_raw": pt * (1 - raw_factor),
        "rawPt": pt * (1 - raw_factor),
        "muonSubtrFactor": rng.uniform(0, 0.1, n),
        "muonSubtrDeltaPhi": rng.uniform(-0.1, 0.1, n),
        "chEmEF": rng.uniform(0, 0.5, n),
        "neEmEF": rng.uniform(0, 0.5, n),
        "EmEF": rng.uniform(0, 1, n),
    }
    for direction in ("up", "down"):
        # a different shift for each jet, so that the variations change the pt order
        shift = rng.uniform(0.7, 1.3, n)
        fields[f"pt_JES_Total_{direction}"] = pt * shift
        fields[f"mass_JES_Total_{direction}"] = pt / 10 * shift
    return ak.unflatten(ak.Array(fields), counts)


def make_events():
    rng = np.random.default_rng(1)
    met = {"pt": rng.uniform(5, 100, N_EVENTS), "phi": rng.uniform(-np.pi, np.pi, N_EVENTS)}
    leptons = ak.unflatten(
        ak.Array({"pt": rng.uniform(10, 100, 2 * N_EVENTS), "phi": rng.uniform(-3, 3, 2 * N_EVENTS)}), 2
    )
    return ak.Array({
        "Jet": make_jets(rng), "FatJet": make_jets(rng), "CorrT1METJet": make_jets(rng),
        "Electron": leptons, "Muon": leptons,
        "RawPuppiMET": ak.zip(met), "PuppiMET": ak.zip(met),
    })


class SyntheticJets(JetsCalibrator):
    """JetsCalibrator with the calibrated jets taken from the events."""

    name = "jet_calibration"

    def initialize(self, events):
        self.jetcoll_to_alias = {"Jet": "AK4PFPuppi", "FatJet": "AK8PFPuppi"}
        self.jets_calibrated = {coll: events[coll] for coll in self.jetcoll_to_alias}
        self.calibrated_collections = list(self.jetcoll_to_alias)
        self._variations = AK4 + AK8


class SyntheticElectrons(Calibrator):
    name = "synthetic_electron_scale"
    has_variations = True
    calibrated_collections = ["Electron.pt"]

    def initialize(self, events):
        self._variations = ["ele_scaleUp"]
        self.pt = events.Electron.pt

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        return {"Electron.pt": self.pt * (1.05 if variation == "ele_scaleUp" else 1.01)}


def make_params(**met_options):
    return OmegaConf.create({
        "jets_calibration": {
            "collection": {YEAR: {"AK4PFPuppi": "Jet", "AK8PFPuppi": "FatJet"}},
            "sort_by_pt": {YEAR: {"AK4PFPuppi": True, "AK8PFPuppi": True}},
        },
        "met_calibration": {YEAR: {
            "apply_MC": True, "apply_data": True, "MET_collection": "PuppiMET",
            "RawMET_collection": "RawPuppiMET", "CorrT1METJet_collection": "CorrT1METJet",
            "Jet_collection": "Jet", **met_options,
        }},
    })


def make_manager(events, **met_options):
    return CalibratorsManager(
        [SyntheticJets, SyntheticElectrons, METCalibrator], events, make_params(**met_options),
        metadata={"isMC": True, "year": YEAR},
    )


def snapshot(events):
    out = {f"PuppiMET.{f}": ak.to_numpy(events.PuppiMET[f]) for f in events.PuppiMET.fields}
    for coll in ("Jet", "FatJet"):
        for field in ("pt", "mass", "rawFactor", JET_SORTIDX_FIELD):
            out[f"{coll}.{field}"] = ak.to_numpy(ak.flatten(events[coll][field]))
    return out


@pytest.fixture
def term_calls(monkeypatch):
    """Count the computations of each MET term."""
    calls = {}
    for method in ("_jet_term", "_corrT1METJet_term", "_lepton_term"):
        original = getattr(METCalibrator, method, None)
        if original is None:
            pytest.fail(f"METCalibrator has no {method}: the MET terms are not computed separately")
        calls[method] = 0

        def counted(self, objects, method=method, original=original):
            calls[method] += 1
            return original(self, objects)

        monkeypatch.setattr(METCalibrator, method, counted)
    return calls


def test_met_terms_not_recomputed_for_ak8_variations(term_calls):
    events = make_events()
    met = {}
    for variation, ev in make_manager(events).calibration_loop(events, variations=AK8):
        met[variation] = snapshot(ev)
    assert set(met) == {"nominal", *AK8}
    assert term_calls == {"_jet_term": 1, "_corrT1METJet_term": 1, "_lepton_term": 1}
    for variation in AK8:
        np.testing.assert_array_equal(met[variation]["PuppiMET.pt"], met["nominal"]["PuppiMET.pt"])
        np.testing.assert_array_equal(met[variation]["PuppiMET.phi"], met["nominal"]["PuppiMET.phi"])
        assert not np.array_equal(met[variation]["FatJet.pt"], met["nominal"]["FatJet.pt"])


def test_met_terms_recomputed_only_for_the_variations_that_change_them(term_calls):
    """The nominal terms are reused in any order of the variations (the loop has none)."""
    events = make_events()
    manager = make_manager(events)
    for variation in ["nominal", AK4[0], AK8[0], "ele_scaleUp", AK4[1], AK8[1]]:
        manager.calibrate(events, variation)
        manager.reset_events_to_original(events)
    assert term_calls == {
        "_jet_term": 3,  # nominal and the two AK4 variations
        "_corrT1METJet_term": 1,
        "_lepton_term": 2,  # nominal and ele_scaleUp
    }


@pytest.mark.parametrize("met_options", [{}, {"store_components": True, "max_abs_eta": 4.7}])
def test_loop_gives_the_same_as_a_fresh_manager_per_variation(met_options):
    variations = AK4 + AK8 + ["ele_scaleUp"]
    events = make_events()
    looped = {}
    for variation, ev in make_manager(events, **met_options).calibration_loop(events, variations=variations):
        looped[variation] = snapshot(ev)
        # what a workflow does between the passes must not reach the next one
        ev["Jet", "pt"] = ev.Jet.pt * 0
        ev["FatJet"] = ev.FatJet[:, :0]

    for variation in ["nominal", *variations]:
        events = make_events()
        fresh = snapshot(make_manager(events, **met_options).calibrate(events, variation))
        assert fresh.keys() == looped[variation].keys()
        for name in fresh:
            np.testing.assert_array_equal(looped[variation][name], fresh[name], err_msg=f"{variation} {name}")

    for variation in AK4 + ["ele_scaleUp"]:
        assert not np.array_equal(looped[variation]["PuppiMET.pt"], looped["nominal"]["PuppiMET.pt"])


@pytest.mark.parametrize("collection,field", [
    ("Jet", field) for field in
    ("pt", "eta", "phi", "rawFactor", "jer_factor", "muonSubtrFactor", "muonSubtrDeltaPhi", "chEmEF", "neEmEF")
] + [
    ("CorrT1METJet", field) for field in
    ("rawPt", "eta", "phi", "rawFactor", "jer_factor", "muonSubtrFactor", "muonSubtrDeltaPhi", "EmEF")
] + [("Electron", "pt"), ("Electron", "phi"), ("Muon", "pt"), ("Muon", "phi")])
def test_met_follows_every_input(collection, field):
    """A change of any field the MET reads must trigger the recomputation."""
    events = make_events()
    for coll in ("Jet", "CorrT1METJet"):
        events[coll, "jer_factor"] = ak.ones_like(events[coll].phi) * 1.1
    params = make_params(propagate_jer=False, max_abs_eta=2.5)
    orig = {"Electron.pt": events.Electron.pt * 0.98, "Muon.pt": events.Muon.pt * 0.98}

    def calibrator():
        return METCalibrator(params, {"isMC": True, "year": YEAR})

    reused = calibrator()
    before = ak.to_numpy(reused.calibrate(events, orig, "nominal")["PuppiMET.pt"])
    events[collection, field] = events[collection, field] * 0.8
    after = ak.to_numpy(reused.calibrate(events, orig, "nominal")["PuppiMET.pt"])
    expected = ak.to_numpy(calibrator().calibrate(events, orig, "nominal")["PuppiMET.pt"])
    np.testing.assert_array_equal(after, expected)
    assert not np.array_equal(after, before)


def test_missing_values_are_never_reused(term_calls):
    events = make_events()
    events["Electron", "pt"] = ak.mask(events.Electron.pt, events.Electron.pt > 20)
    orig = {"Electron.pt": events.Electron.pt * 0.98}
    calibrator = METCalibrator(make_params(), {"isMC": True, "year": YEAR})
    first = calibrator.calibrate(events, orig, "nominal")
    second = calibrator.calibrate(events, orig, "nominal")
    assert term_calls["_lepton_term"] == 2
    assert term_calls["_jet_term"] == 1
    assert ak.to_list(first["PuppiMET.pt"]) == ak.to_list(second["PuppiMET.pt"])
