"""Offline unit tests for the deltaR-based trigger object matching."""
import awkward as ak
import pytest
from coffea.nanoevents.methods import vector

from pocket_coffea.lib.cut_functions import get_trigger_object_matching
from pocket_coffea.lib.triggers import (
    get_trigger_object_ids,
    get_trigger_object_matching_mask,
    trigger_object_matching_mask,
)

ak.behavior.update(vector.behavior)


def _obj(eta, phi, **extra):
    fields = {
        "pt": [[30.0] * len(e) for e in eta],
        "eta": eta,
        "phi": phi,
        "mass": [[0.0] * len(e) for e in eta],
    }
    fields.update(extra)
    return ak.zip(fields, with_name="PtEtaPhiMLorentzVector")


def _events():
    # event 0: jet 0 is close to a jet trigger object, jet 1 only to a muon one
    # event 1: no trigger object at all
    # event 2: both jets close to the same jet trigger object
    # event 3: no jets
    jets = _obj(
        eta=[[0.0, 2.0], [0.0], [0.0, 0.1], []],
        phi=[[0.0, 1.0], [0.0], [0.0, 0.1], []],
    )
    trigobj = _obj(
        eta=[[0.01, 2.01], [], [0.05], [0.0]],
        phi=[[0.01, 1.01], [], [0.05], [0.0]],
        id=[[1, 13], [], [1], [1]],
    )
    return ak.zip({"JetGood": jets, "TrigObj": trigobj}, depth_limit=1)


def _mask(cut, events):
    return ak.to_list(cut.get_mask(events, processor_params={}))


def test_get_trigger_object_ids():
    assert get_trigger_object_ids(None) is None
    assert get_trigger_object_ids("Jet") == get_trigger_object_ids(1) == [1]
    assert get_trigger_object_ids(["Electron", 22]) == [11, 22]
    with pytest.raises(ValueError):
        get_trigger_object_ids("NotAType")


def test_per_object_mask():
    events = _events()
    jet_only = trigger_object_matching_mask(events.JetGood, events.TrigObj, 0.5, "Jet")
    any_type = trigger_object_matching_mask(events.JetGood, events.TrigObj, 0.5)
    assert ak.to_list(jet_only) == [[True, False], [False], [True, True], []]
    # without the id selection the second jet of event 0 is matched to the muon object
    assert ak.to_list(any_type) == [[True, True], [False], [True, True], []]


def test_event_mask_min_matched():
    events = _events()

    def mask(min_matched):
        return ak.to_list(get_trigger_object_matching_mask(
            events, "JetGood", dr_max=0.5, trigger_object_id="Jet", min_matched=min_matched
        ))

    # "all": events with no jets pass
    assert mask("all") == [False, False, True, True]
    assert mask(1) == [True, False, True, False]
    assert mask(2) == [False, False, True, False]


def test_cut():
    events = _events()
    cut = get_trigger_object_matching(collection="JetGood", trigger_object_id="Jet", dr_max=0.5)
    cut_min = get_trigger_object_matching(
        collection="JetGood", trigger_object_id="Jet", dr_max=0.5, min_matched=1
    )
    assert cut.name == "trigger_object_matching_JetGood_dr0.5_id1"
    assert cut.params["trigger_object_id"] == [1]
    assert cut_min.name == "trigger_object_matching_JetGood_dr0.5_id1_min1"
    assert _mask(cut, events) == [False, False, True, True]
    assert _mask(cut_min, events) == [True, False, True, False]


@pytest.mark.parametrize("min_matched", ["any", -1, 1.5, True])
def test_invalid_min_matched(min_matched):
    with pytest.raises(ValueError):
        get_trigger_object_matching(min_matched=min_matched)
