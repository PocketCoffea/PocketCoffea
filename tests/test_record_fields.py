"""Setting several fields at once gives what setting them one by one gives (no EOS needed)."""
import awkward as ak
import numpy as np
import pytest

from pocket_coffea.lib.calibrators.calibrator import Calibrator
from pocket_coffea.lib.calibrators.calibrators_manager import CalibratorsManager
from pocket_coffea.utils.record_fields import _AWKWARD1, set_fields, with_fields

# ak.virtual and the count of the record rebuilds exist only in awkward 1
awkward1_only = pytest.mark.skipif(not _AWKWARD1, reason="awkward 1 internals")


def _events(lazy=False):
    events = ak.Array({
        "event": [1, 2, 3, 4],
        "Jet": ak.zip({"pt": [[50., 40.], [], [30.], [60., 20., 10.]],
                       "eta": [[0.1, 0.2], [], [0.3], [0.4, 0.5, 0.6]],
                       # a full vector: coffea's vector behaviors refuse one without phi and mass
                       "phi": [[0., 1.], [], [2.], [3., -1., -2.]],
                       "mass": [[5., 4.], [], [3.], [6., 2., 1.]]}, with_name="PtEtaPhiMLorentzVector"),
        "Electron": ak.zip({"pt": [[10.], [20., 5.], [], [7.]], "eta": [[1.], [2., 0.], [], [0.]]}),
        "MET": ak.zip({"pt": [1., 2., 3., 4.], "phi": [0., 1., 2., 3.]}),
    })
    if not lazy:
        return events
    # fields read on first use and kept in a cache, as in NanoEvents
    return ak.zip({f: ak.virtual(lambda f=f: events[f], length=len(events), cache={}) for f in events.fields},
                  depth_limit=1)


def _one_by_one(array, values):
    for name, value in values.items():
        array[tuple(name.split(".")) if "." in name else name] = value


def _assert_same(a, b):
    assert a.fields == b.fields
    assert str(ak.type(a)) == str(ak.type(b))
    assert ak.to_list(a) == ak.to_list(b)
    for f in a.fields:
        assert a[f].fields == b[f].fields


CASES = {
    "collection": lambda e: {"Jet": e.Jet[:, ::-1]},
    "two collections": lambda e: {"Jet": e.Jet[:, ::-1], "MET": e.MET},
    "nested": lambda e: {"Electron.pt": e.Electron.pt * 2, "Electron.pt_original": e.Electron.pt},
    "nested in a flat collection": lambda e: {"MET.pt": e.MET.pt + 1, "MET.phi": -e.MET.phi},
    "collection, then its field": lambda e: {"Jet": e.Jet[:, ::-1], "Jet.pt": e.Jet.pt * 3},
    "field, then its collection": lambda e: {"Jet.pt": e.Jet.pt * 3, "Jet": e.Jet[:, ::-1]},
    "new field": lambda e: {"nJet": ak.num(e.Jet), "event": e.event + 1},
    "new number of objects": lambda e: {"Jet": e.Jet[e.Jet.pt > 25]},
    "numpy array": lambda e: {"weight": np.arange(4.), "MET.pt": np.ones(4)},
    "scalar": lambda e: {"weight": 2., "Jet.scale": 1.5, "MET.pt": e.MET.pt},
    "missing values": lambda e: {"lead": ak.firsts(e.Jet.pt), "MET.x": ak.firsts(e.Electron.pt)},
    "empty": lambda e: {},
}


@pytest.mark.parametrize("lazy", [False, pytest.param(True, marks=awkward1_only)])
@pytest.mark.parametrize("case", CASES)
def test_set_fields_same_as_one_by_one(case, lazy):
    expected, got = _events(lazy), _events(lazy)
    _one_by_one(expected, CASES[case](expected))
    set_fields(got, CASES[case](got))
    _assert_same(got, expected)


def test_with_fields_does_not_modify_the_input():
    jets = _events().Jet
    out = with_fields(jets, {"pt": jets.pt * 2, "mass": jets.pt})
    assert jets.fields == ["pt", "eta", "phi", "mass"] and ak.to_list(jets) == ak.to_list(_events().Jet)
    expected = ak.with_field(ak.with_field(jets, jets.pt * 2, "pt"), jets.pt, "mass")
    _assert_same(out, expected)
    assert out.layout.content.parameter("__record__") == "PtEtaPhiMLorentzVector"


class _Jets(Calibrator):
    name = "jets"
    has_variations = True
    isMC_only = False
    calibrated_collections = ["Jet", "Jet2"]

    def __init__(self, params, metadata, do_variations=True, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)
        self._variations = ["jetsUp", "jetsDown"]

    def initialize(self, events):
        self.jets = events.Jet

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        scale = {"jetsUp": 2., "jetsDown": 0.5}.get(variation, 1.5)
        jets = ak.with_field(self.jets, self.jets.pt * scale, "pt")
        return {"Jet": jets, "Jet2": jets}


class _MET(Calibrator):
    """Reads the jets of the previous calibrator."""
    name = "met"
    has_variations = False
    isMC_only = False
    calibrated_collections = ["MET.pt", "MET.phi", "MET.sumJet"]

    def initialize(self, events):
        pass

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        sum_jet = ak.sum(events.Jet.pt, axis=1)
        return {"MET.pt": events.MET.pt + sum_jet, "MET.phi": events.MET.phi + 1, "MET.sumJet": sum_jet}


def test_calibration_loop(monkeypatch):
    events, original = _events(), _events()
    manager = CalibratorsManager([_Jets, _MET], events, {}, metadata={"isMC": True, "year": "2022_preEE"})

    # count the rebuilds of the events record (each ak.with_field is one), with awkward 1
    rebuilt = []
    if _AWKWARD1:
        broadcast_and_apply = ak._util.broadcast_and_apply

        def spy(inputs, *args, **kwargs):
            keys = inputs[0].keys() if hasattr(inputs[0], "keys") else []
            rebuilt.append("Jet" in keys and "MET" in keys)
            return broadcast_and_apply(inputs, *args, **kwargs)

        monkeypatch.setattr(ak._util, "broadcast_and_apply", spy)

    passes = 0
    for variation, calibrated in manager.calibration_loop(events, variations_for_calibrators=["jets"]):
        passes += 1
        scale = {"jetsUp": 2., "jetsDown": 0.5, "nominal": 1.5}[variation]
        pt = original.Jet.pt * scale
        assert ak.to_list(calibrated.Jet.pt) == ak.to_list(pt)
        # the second calibrator sees the jets of the first, and the original MET
        assert ak.to_list(calibrated.MET.pt) == ak.to_list(original.MET.pt + ak.sum(pt, axis=1))
        assert ak.to_list(calibrated.MET.phi) == ak.to_list(original.MET.phi + 1)

    assert passes == 3
    for collection in original.fields:
        for field in original[collection].fields or [None]:
            a, b = (x[collection] if field is None else x[collection, field] for x in (events, original))
            assert ak.to_list(a) == ak.to_list(b)
    # the events record is rebuilt once per calibrator and once for the reset, not per field
    # (2 + 3 fields set, and reset, in each pass: 10 rebuilds per pass one by one)
    if _AWKWARD1:
        assert sum(rebuilt) == passes * 3
