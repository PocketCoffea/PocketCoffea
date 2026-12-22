"""Only the nominal weights are computed and stored in the shape variation passes (no EOS needed)."""
import awkward as ak
import numpy as np
import pytest

from pocket_coffea.lib import scale_factors
from pocket_coffea.lib.weights import WeightData, WeightDataMultiVariation, WeightLambda
from pocket_coffea.lib.weights.common import common
from pocket_coffea.lib.weights.weights_manager import WeightsManager
from pocket_coffea.parameters import defaults

N = 200
SHAPE = "AK4PFPuppi_JES_TotalUp"


def _manager(weights, year="y", params=None):
    """Every weight is applied in the two categories "cat" and "cat2" (and not inclusively), so the
    two categories' Weights objects receive the same cached WeightData."""
    names = [w.name for w in weights]
    conf = {"inclusive": [], "is_split_bycat": True, "bycategory": {"cat": names, "cat2": names},
            "by_subsample": {}}
    return WeightsManager(params, conf, weights,
                          {"sample": "smp", "dataset": "d", "year": year, "isMC": True})


NOM, UP, DOWN, UP2, DOWN2 = np.random.default_rng(1).uniform(0.5, 1.5, (5, N))
SINGLE = WeightLambda.wrap_func(
    "shapepass_single", lambda p, m, events, s, v: WeightData("", NOM, events.up, events.down),
    has_variations=True)
MULTI = WeightLambda.wrap_func(
    "shapepass_multi",
    lambda p, m, events, s, v: WeightDataMultiVariation("", NOM, ["a", "b"], [events.up, UP2], [events.down, DOWN2]),
    has_variations=True, variations=["a", "b"])


@pytest.mark.parametrize("weight, modifier", [(SINGLE, "shapepass_singleUp"), (MULTI, "shapepass_multi_aUp")])
def test_custom_weight_has_modifiers_only_in_the_nominal_pass(weight, modifier):
    events = ak.Array({"up": UP.copy(), "down": DOWN.copy()})
    wm = _manager([weight])

    wm.compute(events, N, "nominal")
    for category in ("cat", "cat2"):
        np.testing.assert_array_equal(wm.get_weight(category), NOM)
    np.testing.assert_allclose(wm.get_weight("cat", modifier=modifier), UP)
    # Each category has its own copy of the variation: dividing the one of "cat" did not change it
    np.testing.assert_allclose(wm._weightsByCat["cat2"].weight(modifier), UP)

    wm.compute(events, N, SHAPE)
    for category in ("cat", "cat2"):
        np.testing.assert_array_equal(wm.get_weight(category), NOM)
        assert not wm._weightsByCat[category].variations
    with pytest.raises(ValueError, match="not available"):
        wm.get_weight("cat", modifier=modifier)

    # coffea divides the variations in place: not those of the events
    np.testing.assert_array_equal(events.up, UP)
    np.testing.assert_array_equal(events.down, DOWN)


@pytest.fixture(scope="module")
def params():
    try:
        params = defaults.get_default_parameters()
    except FileNotFoundError as err:
        pytest.skip(f"default parameters need /cvmfs: {err}")
    # The object selection is defined by each analysis
    params["object_preselection"] = {
        "Electron": {"id": "mvaIso_WP80"},
        "Jet": {"puId": {"wp": "L", "value": 4, "maxpt": 50.0}},
    }
    return params


def _events():
    rng = np.random.default_rng(3)
    counts = rng.integers(0, 4, N)

    def collection(**extra):
        n = counts.sum()
        fields = {"pt": rng.uniform(30, 100, n), "eta": rng.uniform(-2.3, 2.3, n), "phi": rng.uniform(-3, 3, n)}
        fields.update(extra)
        return ak.unflatten(ak.Array(fields), counts)

    n = counts.sum()
    ele_eta = rng.uniform(-2.3, 2.3, n)
    return ak.Array({
        "ElectronGood": collection(eta=ele_eta, etaSC=ele_eta, deltaEtaSC=np.zeros(n), pt=rng.uniform(12, 100, n)),
        "MuonGood": collection(),
        "JetGood": collection(puId=np.full(n, 7), genJetIdx=rng.integers(-1, 3, n)),
        "nJetGood": counts,
        "Pileup": ak.Array({"nTrueInt": rng.uniform(10, 50, N)}),
    })


class _SpyCorrections:
    """A correction set that records the string arguments of each evaluation."""

    def __init__(self, cset, log):
        self.cset, self.log = cset, log

    def __getitem__(self, name):
        correction, log = self.cset[name], self.log

        class Spy:
            def evaluate(self, *args):
                log.append({a for a in args if isinstance(a, str)})
                return correction.evaluate(*args)

        return Spy()


VARIED = {"up", "down", "systup", "systdown", "sfup", "sfdown"}


@pytest.mark.parametrize("weight, year", [
    (common.pileup, "2022_preEE"),
    (common.SF_ele_reco, "2022_preEE"),
    (common.SF_ele_reco, "2023_preBPix"),  # binned in phi too
    (common.SF_ele_id, "2022_preEE"),
    (common.SF_ele_promptMVA, "2024"),
    (common.SF_ele_trigger, "2022_preEE"),
    (common.SF_mu_id, "2022_preEE"),
    (common.SF_mu_iso, "2022_preEE"),
    (common.SF_mu_leading_trigger, "2022_preEE"),
    (common.SF_mu_promptMVA, "2022_preEE"),
    (common.SF_mu_promptMVA, "2024"),  # product of two maps
    (common.SF_jet_puId, "2018"),
], ids=lambda x: x if isinstance(x, str) else x.name)
def test_common_weight_evaluates_no_variation_in_shape_passes(params, weight, year, monkeypatch):
    log = []
    load = scale_factors.load_correction_set
    monkeypatch.setattr(scale_factors, "load_correction_set", lambda path: _SpyCorrections(load(path), log))
    wm = _manager([weight], year, params)
    events = _events()

    wm.compute(events, N, "nominal")
    nominal = wm.get_weight("cat")
    assert not np.allclose(nominal, 1)
    assert wm._weightsByCat["cat"].variations == {f"{weight.name}Up", f"{weight.name}Down"}
    assert not np.allclose(wm.get_weight("cat", modifier=f"{weight.name}Up"), nominal)
    assert any(args & VARIED for args in log)

    log.clear()
    wm.compute(events, N, SHAPE)
    np.testing.assert_array_equal(wm.get_weight("cat"), nominal)
    assert log and not any(args & VARIED for args in log)
