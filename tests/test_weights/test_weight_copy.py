"""The WeightsManager copies the arrays of a weight before coffea's Weights.add divides the
variations in place, but copies only their values: copy.deepcopy also copied what an array
refers to (under awkward 2 the attrs of an array from NanoEvents hold the events factory and its
uproot files), which made those copies most of the processing time."""
import awkward as ak
import numpy as np
import pytest

from pocket_coffea.lib.weights import WeightLambda
from pocket_coffea.lib.weights.weights_manager import WeightsManager

N = 4


class NoDeepcopy(np.ndarray):
    """A weight array that refers to something that must not be deep-copied."""

    def __deepcopy__(self, memo):
        raise AssertionError("the weight array was deep-copied")


class Unpicklable:
    def __deepcopy__(self, memo):
        raise AssertionError("the attrs of the weight array were deep-copied")


def manager(weights, bycat=False):
    names = [w.name for w in weights]
    if bycat:  # the same weight in two categories: its cached output is added twice
        conf = {"inclusive": [], "bycategory": {"c1": names, "c2": names}, "is_split_bycat": True}
    else:
        conf = {"inclusive": names, "bycategory": {}, "is_split_bycat": False}
    conf["by_subsample"] = {}
    return WeightsManager({}, conf, weights, {"sample": "s", "dataset": "d", "year": "y", "isMC": True})


def arrays(*values, cls=NoDeepcopy):
    return [np.full(N, v).view(cls) for v in values]


def test_weight_arrays_not_deep_copied():
    w = WeightLambda.wrap_func("copytest_single", lambda p, m, e, s, v: arrays(2., 3., 1.), has_variations=True)
    wm = manager([w])
    wm.compute(ak.Array(np.zeros(N)), N)
    assert np.allclose(wm.get_weight("c1"), 2)
    assert np.allclose(wm.get_weight("c1", modifier="copytest_singleUp"), 3)
    assert np.allclose(wm.get_weight("c1", modifier="copytest_singleDown"), 1)


def test_multivariation_arrays_not_deep_copied():
    w = WeightLambda.wrap_func(
        "copytest_multi",
        lambda p, m, e, s, v: [arrays(2.)[0], ["a", "b"], arrays(3., 4.), arrays(1., 0.5)],
        has_variations=True, variations=["a", "b"])
    wm = manager([w])
    wm.compute(ak.Array(np.zeros(N)), N)
    assert np.allclose(wm.get_weight("c1", modifier="copytest_multi_aUp"), 3)
    assert np.allclose(wm.get_weight("c1", modifier="copytest_multi_bDown"), 0.5)


@pytest.mark.skipif(int(ak.__version__.split(".")[0]) < 2, reason="awkward arrays have attrs from awkward 2 on")
def test_awkward_attrs_not_deep_copied():
    def func(p, m, e, s, v):
        return [ak.Array(np.full(s, x), attrs={"factory": Unpicklable()}) for x in (2., 3., 1.)]

    wm = manager([WeightLambda.wrap_func("copytest_attrs", func, has_variations=True)])
    wm.compute(ak.Array(np.zeros(N)), N)
    assert np.allclose(wm.get_weight("c1", modifier="copytest_attrsUp"), 3)


def test_weight_arrays_not_modified_in_place():
    up, down = np.full(N, 3.), np.full(N, 1.)
    nominal = np.full(N, 2.)
    w = WeightLambda.wrap_func("copytest_inplace", lambda p, m, e, s, v: [nominal, up, down], has_variations=True)
    wm = manager([w], bycat=True)
    wm.compute(ak.Array(np.zeros(N)), N)
    assert np.all(up == 3.) and np.all(down == 1.) and np.all(nominal == 2.)
    for cat in ("c1", "c2"):
        assert np.allclose(wm.get_weight(cat, modifier="copytest_inplaceUp"), 3)
        assert np.allclose(wm.get_weight(cat, modifier="copytest_inplaceDown"), 1)
