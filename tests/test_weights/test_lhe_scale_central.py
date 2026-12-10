import awkward as ak
import numpy as np

from pocket_coffea.lib.weights import WeightWrapper, WeightData
from pocket_coffea.lib.weights.common.common import sf_lhe_scale_central


def _events(scale_weights, orig, gen):
    return ak.Array({
        "LHEScaleWeight": scale_weights,
        "LHEWeight": {"originalXWGTUP": orig},
        "genWeight": gen,
    })


def test_standard_sample_is_one():
    # generator central scale == card central scale: [4] == 1, genWeight == originalXWGTUP
    sw = [[1.2, 1.1, 1.05, 1.02, 1.0, 0.98, 0.9, 0.85, 0.8]] * 3
    orig = [2.0, -3.0, 5.0]
    ev = _events(sw, orig, orig)
    assert np.allclose(ak.to_numpy(sf_lhe_scale_central(ev)), 1.0)


def test_shifted_central_scale():
    # TTBB-TTto*-like: genWeight = originalXWGTUP * LHEScaleWeight[5]
    sw = [[2.4, 2.2, 2.0, 1.2, 1.1, 1.0, 0.7, 0.6, 0.55],
          [2.3, 2.1, 1.9, 1.15, 1.07, 1.0, 0.65, 0.6, 0.5]]
    orig = np.array([4.0, -2.0])
    gen = orig * np.array([s[5] for s in sw])
    ev = _events(sw, orig, gen)
    expected = np.array([s[4] / s[5] for s in sw])
    assert np.allclose(ak.to_numpy(sf_lhe_scale_central(ev)), expected)


def test_guards():
    # wrong number of scale weights, or genWeight == 0 -> factor 1
    sw = [[1.0] * 8, [1.0, 1.0, 1.0, 1.0, 1.3, 1.0, 1.0, 1.0, 1.0]]
    ev = _events(sw, [1.0, 1.0], [1.0, 0.0])
    assert np.allclose(ak.to_numpy(sf_lhe_scale_central(ev)), [1.0, 1.0])


def test_weight_class():
    from pocket_coffea.lib.weights.common import common_weights  # noqa: F401  (registers the weights)
    sw = [[2.4, 2.2, 2.0, 1.2, 1.1, 1.0, 0.7, 0.6, 0.55]]
    ev = _events(sw, [4.0], [4.0])
    cls = WeightWrapper.get_weight_class_from_name("sf_lhe_scale_central")
    w = cls(None, {}).compute(ev, 1, "nominal")
    assert isinstance(w, WeightData)
    assert np.allclose(ak.to_numpy(w.nominal), [1.1])
