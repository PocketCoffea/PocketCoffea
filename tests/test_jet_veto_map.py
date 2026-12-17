"""Offline unit tests for the per-jet jet veto map (`jet_veto_map_mask`), the event
veto built on it (`get_JetVetoMap_Mask`) and the `jet_veto_map` key of `jet_selection`."""
import awkward as ak
import numpy as np
import pytest
from correctionlib import schemav2 as cs
from omegaconf import OmegaConf

from pocket_coffea.lib.cut_functions import get_JetVetoMap
from pocket_coffea.lib.jets import jet_selection, jet_veto_map_mask

YEAR = "2024"


def _write_vetomap(path):
    # vetoed region: 1 < eta < 2, 0 < phi < 1 (value 100), 0 elsewhere
    eta_edges = [-5.191, 1.0, 2.0, 5.191]
    phi_edges = [-3.1416, 0.0, 1.0, 3.1416]
    content = []
    for i in range(len(eta_edges) - 1):
        for j in range(len(phi_edges) - 1):
            content.append(100.0 if (i, j) == (1, 1) else 0.0)
    corr = cs.Correction(
        name="vetomap_test",
        version=1,
        inputs=[
            cs.Variable(name="type", type="string"),
            cs.Variable(name="eta", type="real"),
            cs.Variable(name="phi", type="real"),
        ],
        output=cs.Variable(name="veto", type="real"),
        data=cs.Category(
            nodetype="category",
            input="type",
            content=[
                cs.CategoryItem(
                    key="jetvetomap",
                    value=cs.MultiBinning(
                        nodetype="multibinning",
                        inputs=["eta", "phi"],
                        edges=[eta_edges, phi_edges],
                        content=content,
                        flow="clamp",
                    ),
                )
            ],
        ),
    )
    cset = cs.CorrectionSet(schema_version=2, corrections=[corr])
    path.write_text(cset.json(exclude_unset=True))
    return str(path)


class _Events(dict):
    """Minimal events: a dict of collections with a `metadata` attribute."""

    metadata = {"nano_version": 9, "isMC": True}


def _params(vetomap_file, jet_cuts=None):
    return OmegaConf.create(
        {
            "jet_scale_factors": {
                "vetomaps": {YEAR: {"file": vetomap_file, "name": "vetomap_test"}}
            },
            "default_nano_version": {YEAR: 9},
            "object_preselection": {"Jet": jet_cuts or {}},
        }
    )


def _events():
    # event 0: jet 0 in the vetoed region, jet 1 outside
    # event 1: jet in the vetoed region but pt < 15 GeV -> not considered
    # event 2: jet in the vetoed region but EM fraction >= 0.9 -> not considered
    # event 3: jet in the vetoed region but failing tightLepVeto -> not considered
    # event 4: no jets
    # event 5: jet in the vetoed region with pt < 15 GeV, but pt_alt > 15 GeV
    jets = ak.zip(
        {
            "pt": [[40.0, 40.0], [10.0], [40.0], [40.0], [], [10.0]],
            "pt_alt": [[40.0, 40.0], [10.0], [40.0], [40.0], [], [20.0]],
            "eta": [[1.5, -1.5], [1.5], [1.5], [1.5], [], [1.5]],
            "phi": [[0.5, 0.5], [0.5], [0.5], [0.5], [], [0.5]],
            "neEmEF": [[0.1, 0.1], [0.1], [0.5], [0.1], [], [0.1]],
            "chEmEF": [[0.1, 0.1], [0.1], [0.5], [0.1], [], [0.1]],
            "jetId": [[6, 6], [6], [6], [2], [], [6]],
        }
    )
    return _Events(Jet=jets)


@pytest.fixture
def vetomap_file(tmp_path):
    return _write_vetomap(tmp_path / "vetomap.json")


def test_jet_veto_map_mask_per_jet(vetomap_file):
    mask = jet_veto_map_mask(_events(), YEAR, _params(vetomap_file))
    assert ak.to_list(mask) == [[False, True], [True], [True], [True], [], [True]]


def test_jet_veto_map_mask_pt_field(vetomap_file):
    mask = jet_veto_map_mask(_events(), YEAR, _params(vetomap_file), pt_field="pt_alt")
    assert ak.to_list(mask)[5] == [False]


def test_event_veto_is_all_of_per_jet_mask(vetomap_file):
    params = _params(vetomap_file)
    cut = get_JetVetoMap()
    event_mask = cut.function(_events(), cut.params, YEAR, params, sample="s", isMC=True)
    assert ak.to_list(event_mask) == [False, True, True, True, True, True]
    cut_alt = get_JetVetoMap(name="JetVetoMaps_alt", pt_field="pt_alt")
    event_mask_alt = cut_alt.function(_events(), cut_alt.params, YEAR, params, sample="s", isMC=True)
    assert ak.to_list(event_mask_alt) == [False, True, True, True, True, False]


@pytest.mark.parametrize(
    "veto_cfg, expected",
    [
        (None, [2, 1, 1, 1, 0, 1]),
        (True, [1, 1, 1, 1, 0, 1]),
        ({"pt_field": "pt_alt"}, [1, 1, 1, 1, 0, 0]),
    ],
)
def test_jet_selection_jet_veto_map(vetomap_file, veto_cfg, expected):
    cuts = {"pt": 0.0, "eta": 5.0, "jetId": 0}
    if veto_cfg is not None:
        cuts["jet_veto_map"] = veto_cfg
    params = _params(vetomap_file, cuts)
    params.jets_calibration = {"jets_mitigation": None}
    jets, _ = jet_selection(_events(), "Jet", params, YEAR)
    assert ak.to_list(ak.num(jets)) == expected
    if veto_cfg is True:
        # the vetoed jet of event 0 is removed, the other one kept
        assert ak.to_list(jets.eta[0]) == [-1.5]
