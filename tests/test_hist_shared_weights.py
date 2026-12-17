"""The histogram filling shares the inclusive weights between categories (no EOS needed)."""
from collections import Counter

import awkward as ak
import numpy as np
import pytest

from pocket_coffea.lib.hist_manager import Axis, HistConf, HistManager
from pocket_coffea.lib.weights import WeightLambda
from pocket_coffea.lib.weights.weights_manager import WeightsManager

N = 50
CATS = [f"c{i}" for i in range(20)]
OWN = "c3"  # the category with weights of its own in the by-category tests
SUBSAMPLES = ["A", "B"]


def _weight(name, seed):
    nom, up, down = np.random.default_rng(seed).uniform(0.5, 1.5, (3, N))
    return WeightLambda.wrap_func(
        name, lambda p, m, e, s, v: [nom, up, down], has_variations=True
    )


WEIGHTS = [_weight(f"sharedtest_{n}", i) for i, n in enumerate(["incl", "cat", "sub", "subcat"])]
INCL, CAT, SUB, SUBCAT = [w.name for w in WEIGHTS]


class _Calibrators:
    def get_available_variations(self, name):
        return ["JES_Up", "JES_Down"] if name == "JES" else []


class _Masks:
    def __init__(self, masks):
        self.masks = masks

    def get_masks(self):
        return self.masks.items()


def _setup(by_category, has_subsamples):
    def conf(inclusive, own):
        return {"inclusive": [inclusive], "is_split_bycat": by_category,
                "bycategory": {OWN: [own]} if by_category else {}}

    def variations(inclusive, own):
        return {"weights": {c: [inclusive] + ([own] if by_category and c == OWN else []) for c in CATS},
                "shape": {c: ["JES"] for c in CATS}}

    subs = SUBSAMPLES if has_subsamples else ["smp"]
    by_sub = [f"smp__{s}" for s in subs] if has_subsamples else []
    wm = WeightsManager(
        {}, {**conf(INCL, CAT), "by_subsample": {s: conf(SUB, SUBCAT) for s in by_sub}}, WEIGHTS,
        {"sample": "smp", "dataset": "d", "year": "y", "isMC": True},
    )
    rng = np.random.default_rng(7)
    events = ak.Array({"x": rng.uniform(0, 1, N)})
    wm.compute(events, N)
    hm = HistManager(
        {"x": HistConf([Axis(coll="events", field="x", bins=5, start=0, stop=1, label="x")])},
        "y", "smp", has_subsamples, subs, {c: None for c in CATS},
        {**variations(INCL, CAT), "by_subsample": {s: variations(SUB, SUBCAT) for s in by_sub}},
        wm, _Calibrators(), {}, custom_axes=[], isMC=True,
    )
    cats = {c: rng.uniform(0, 1, N) > 0.4 for c in CATS}
    sub_masks = {s: rng.uniform(0, 1, N) > 0.3 for s in subs}
    return wm, hm, events, cats, sub_masks


def _fill(hm, events, cats, sub_masks, shape_variation):
    hm.fill_histograms(events, _Masks(cats), subsamples=_Masks(sub_masks),
                       shape_variation=shape_variation, metadata={})


@pytest.mark.parametrize("shape_variation", ["nominal", "JES_Up"])
@pytest.mark.parametrize("has_subsamples", [False, True])
@pytest.mark.parametrize("by_category", [False, True])
def test_inclusive_weights_computed_once(by_category, has_subsamples, shape_variation, monkeypatch):
    wm, hm, *inputs = _setup(by_category, has_subsamples)
    calls = Counter()
    get_weight, get_weight_sub = wm.get_weight, wm.get_weight_only_subsample

    def spy(category=None, subsample=None, modifier=None):
        calls["sample", category == OWN and by_category, modifier] += 1
        return get_weight(category, subsample, modifier)

    def spy_sub(subsample, category=None, modifier=None):
        calls[subsample, category == OWN and by_category, modifier] += 1
        return get_weight_sub(subsample, category, modifier)

    monkeypatch.setattr(wm, "get_weight", spy)
    monkeypatch.setattr(wm, "get_weight_only_subsample", spy_sub)
    _fill(hm, *inputs, shape_variation)

    # One call per variation for all the categories that share the inclusive weight,
    # and one per variation for the category with its own.
    assert ("sample", False, None) in calls
    assert (("sample", True, None) in calls) == by_category
    assert (("smp__A", False, None) in calls) == has_subsamples
    assert (("sample", False, f"{INCL}Up") in calls) == (shape_variation == "nominal")
    assert set(calls.values()) == {1}


@pytest.mark.parametrize("has_subsamples", [False, True])
@pytest.mark.parametrize("by_category", [False, True])
def test_histograms_use_the_weight_of_each_category(by_category, has_subsamples):
    wm, hm, events, cats, sub_masks = _setup(by_category, has_subsamples)
    _fill(hm, events, cats, sub_masks, "nominal")
    _fill(hm, events, cats, sub_masks, "JES_Up")

    def factor(get, cat, variation):
        # The nominal weight where this category does not have the variation
        try:
            return get(cat, variation)
        except ValueError:
            return get(cat, None)

    for sub, sub_mask in sub_masks.items():
        histo = hm.get_histogram(sub, "x").hist_obj
        for variation in histo.axes["variation"]:
            if variation == "JES_Down":
                continue  # not filled here
            modifier = None if variation in ("nominal", "JES_Up") else variation
            for cat, cat_mask in cats.items():
                weight = factor(lambda c, m: wm.get_weight(c, modifier=m), cat, modifier)
                if has_subsamples:
                    weight = weight * wm.get_weight_only_subsample(f"smp__{sub}", cat, modifier)
                mask = cat_mask & sub_mask
                expected = histo[{"cat": cat, "variation": variation}].copy().reset()
                expected.fill(ak.to_numpy(events.x)[mask], weight=weight[mask])
                got = histo[{"cat": cat, "variation": variation}]
                assert np.array_equal(got.view(flow=True), expected.view(flow=True)), (sub, cat, variation)
