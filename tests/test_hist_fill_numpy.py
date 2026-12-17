"""The histogram filling converts each axis once and selects per category with numpy (no EOS needed)."""
from collections import Counter

import awkward as ak
import numpy as np
import pytest

from pocket_coffea.lib import hist_manager
from pocket_coffea.lib.hist_manager import Axis, HistConf, HistManager
from pocket_coffea.lib.weights import WeightLambda
from pocket_coffea.lib.weights.weights_manager import WeightsManager

N = 60
CATS = [f"c{i}" for i in range(24)]
SUBSAMPLES = ["A", "B"]


def _weight(name, seed, has_variations=True):
    nom, up, down = np.random.default_rng(seed).uniform(0.5, 1.5, (3, N))
    return WeightLambda.wrap_func(
        name, lambda p, m, e, s, v: [nom, up, down] if has_variations else [nom],
        has_variations=has_variations, isMC_only=False,
    )


# (inclusive, by-subsample) weights; the weights of data have no variations
WEIGHTS = {
    True: (_weight("numpyfill_incl", 0), _weight("numpyfill_sub", 1)),
    False: (_weight("numpyfill_incl_data", 0, False), _weight("numpyfill_sub_data", 1, False)),
}


class _Calibrators:
    def get_available_variations(self, name):
        return ["JES_Up", "JES_Down"] if name == "JES" else []


class _Masks:
    def __init__(self, masks):
        self.masks = masks

    def get_masks(self):
        return self.masks.items()


def _axis(coll, field, **kw):
    return Axis(coll=coll, field=field, bins=5, start=0, stop=1, label=field, **kw)


def _histograms():
    collapse_or, collapse_and = HistConf([_axis("events", "x")]), HistConf([_axis("events", "x")])
    collapse_or.collapse_2D_masks = collapse_and.collapse_2D_masks = True
    collapse_and.collapse_2D_masks_mode = "AND"
    return {
        "x": collapse_or,
        "x_and": collapse_and,
        "jet_pt": HistConf([_axis("Jet", "pt")]),
        "jet_pt_tag": HistConf([_axis("Jet", "pt"), _axis("Jet", "tag")]),  # tag has missing values
        "jet_noweight": HistConf([_axis("Jet", "pt")], no_weights=True, variations=False),
    }


def _per_event_histograms():
    # Not allowed with a mask on the collection, unless the mask is collapsed
    return {
        "jet2": HistConf([_axis("Jet", "pt", pos=1)]),  # missing with fewer than two jets
        "x_jet2": HistConf([_axis("events", "x"), _axis("Jet", "pt", pos=1)]),
        "lep_pt": HistConf([_axis("Lep", "pt")]),  # another number of objects per event
        "custom": HistConf([_axis("custom", "y")]),
    }


def _setup(mask_ndim, has_subsamples, isMC=True):
    rng = np.random.default_rng(3)

    def collection(nmax, missing):
        counts = rng.integers(0, nmax, N)
        tag = ak.Array(np.ma.MaskedArray(rng.uniform(0, 1, counts.sum()), rng.random(counts.sum()) < missing))
        return ak.unflatten(ak.zip({"pt": rng.uniform(-0.2, 1.2, counts.sum()), "tag": tag}), counts)

    events = ak.Array({"x": rng.uniform(0, 1, N), "Jet": collection(6, 0.2), "Lep": collection(3, 0.)})
    incl, sub = WEIGHTS[isMC]
    subs = SUBSAMPLES if has_subsamples else ["smp"]
    by_sub = [f"smp__{s}" for s in subs] if has_subsamples else []

    def conf(name):
        return {"inclusive": [name], "is_split_bycat": False, "bycategory": {}}

    def variations(name):
        return {"weights": {c: [name] for c in CATS}, "shape": {c: ["JES"] for c in CATS}}

    wm = WeightsManager(
        {}, {**conf(incl.name), "by_subsample": {s: conf(sub.name) for s in by_sub}}, [incl, sub],
        {"sample": "smp", "dataset": "d", "year": "y", "isMC": isMC},
    )
    wm.compute(events, N)
    histograms = _histograms() if mask_ndim == 2 else {**_histograms(), **_per_event_histograms()}
    hm = HistManager(
        histograms, "y", "smp", has_subsamples, subs, {c: None for c in CATS},
        {**variations(incl.name), "by_subsample": {s: variations(sub.name) for s in by_sub}},
        wm, _Calibrators(), {}, custom_axes=[], isMC=isMC,
    )
    if mask_ndim == 2:
        cats = {c: events.Jet.pt > rng.uniform(0, 1) for c in CATS}
    else:
        cats = {c: rng.random(N) > 0.4 for c in CATS}
    cats[CATS[5]] = events.Jet.pt > 10 if mask_ndim == 2 else np.zeros(N, dtype=bool)  # empty
    sub_masks = {s: rng.random(N) > 0.3 for s in subs}
    return wm, hm, events, cats, sub_masks, {"y": rng.uniform(0, 1, N)}


def _expected_entries(histo, events, custom, mask, weight, object_weight):
    """Reference: a plain loop over events and objects."""
    rows, weights = [], []
    columns = []
    for ax in histo.axes:
        source = custom if ax.coll == "custom" else events if ax.coll == "events" else events[ax.coll]
        columns.append((ax, ak.to_list(source[ax.field])))
    per_object = histo.axes[0].coll in ("Jet", "Lep") and histo.axes[0].pos is None
    nevents = N if ak.any(mask) else 0  # empty categories are skipped
    mask = ak.to_list(mask)
    for i in range(nevents):
        if per_object:
            n = len(columns[0][1][i])
            selected = mask[i] if isinstance(mask[i], list) else [mask[i]] * n
            for j in range(n):
                row = [values[i][j] for _, values in columns]
                if selected[j] and None not in row:
                    rows.append(row)
                    weights.append(weight[i] * (1. if object_weight is None else object_weight[i][j]))
            continue
        selected = mask[i]
        if isinstance(selected, list):
            selected = all(selected) if histo.collapse_2D_masks_mode == "AND" else any(selected)
        row = [values[i] if ax.pos is None else (values[i] + [None] * 10)[ax.pos] for ax, values in columns]
        if selected and None not in row:
            rows.append(row)
            weights.append(weight[i] * (1. if object_weight is None else object_weight[i]))
    return np.array(rows).reshape(len(rows), len(columns)), np.array(weights)


@pytest.mark.parametrize("custom_weights", [False, True])
@pytest.mark.parametrize("isMC", [True, False])
@pytest.mark.parametrize("has_subsamples", [False, True])
@pytest.mark.parametrize("mask_ndim", [1, 2])
def test_histograms_match_event_loop(mask_ndim, has_subsamples, isMC, custom_weights):
    wm, hm, events, cats, sub_masks, custom = _setup(mask_ndim, has_subsamples, isMC)
    # one custom weight per event and one per jet
    custom_weight = {"x": events.x + 1, "jet_pt_tag": events.Jet.pt + 1} if custom_weights else None
    for shape_variation in ["nominal", "JES_Up"] if isMC else ["nominal"]:
        hm.fill_histograms(events, _Masks(cats), subsamples=_Masks(sub_masks), custom_fields=custom,
                           custom_weight=custom_weight, shape_variation=shape_variation, metadata={})

    def event_weight(get, modifier):
        try:
            return get(modifier)
        except ValueError:
            return get(None)  # variation of the subsample weight only, or of the sample one only

    for sub, sub_mask in sub_masks.items():
        for name, histo in hm.histograms[sub].items():
            h = histo.hist_obj
            for variation in h.axes["variation"] if isMC else [None]:
                if variation == "JES_Down":
                    continue  # not filled here
                modifier = None if variation in (None, "nominal", "JES_Up") else variation
                weight = np.ones(N)
                if not histo.no_weights:
                    weight = event_weight(lambda m: wm.get_weight(CATS[0], modifier=m), modifier)
                    if has_subsamples:
                        weight = weight * event_weight(
                            lambda m: wm.get_weight_only_subsample(f"smp__{sub}", CATS[0], m), modifier)
                object_weight = None
                if custom_weight and name in custom_weight:
                    object_weight = ak.to_list(custom_weight[name])
                for cat, cat_mask in cats.items():
                    sel = {"cat": cat, **({"variation": variation} if isMC else {})}
                    expected = h[sel].copy().reset()
                    rows, weights = _expected_entries(
                        histo, events, custom, cat_mask & sub_mask, weight, object_weight)
                    expected.fill(*rows.T, weight=weights)
                    for field in ("value", "variance"):
                        np.testing.assert_allclose(
                            h[sel].view(flow=True)[field], expected.view(flow=True)[field],
                            rtol=1e-12, err_msg=f"{sub} {name} {cat} {variation}")


def test_axes_converted_once_per_histogram(monkeypatch):
    """The work on the awkward axes does not grow with the number of categories."""
    _, hm, events, cats, sub_masks, custom = _setup(1, False)
    calls = Counter()
    for function in ("flatten", "is_none", "ones_like"):
        original = getattr(ak, function)

        def spy(*args, _function=function, _original=original, **kwargs):
            calls[_function] += 1
            return _original(*args, **kwargs)

        monkeypatch.setattr(hist_manager.ak, function, spy)
    hm.fill_histograms(events, _Masks(cats), subsamples=_Masks(sub_masks), custom_fields=custom,
                       metadata={})
    naxes = sum(len(h.axes) for h in hm.histograms["smp"].values())
    assert sum(calls.values()) <= naxes


def test_mask_on_another_collection_is_an_error():
    _, hm, events, cats, sub_masks, custom = _setup(1, False)
    cats = {c: events.Lep.pt > 0.5 for c in CATS}
    with pytest.raises(ValueError, match="different number of objects"):
        hm.fill_histograms(events, _Masks(cats), subsamples=_Masks(sub_masks),
                           custom_fields=custom, metadata={})


def test_missing_weight_is_an_error():
    _, hm, events, cats, sub_masks, custom = _setup(1, False)
    weight = ak.Array([None] + [1.] * (N - 1))
    cats[CATS[0]] = np.ones(N, dtype=bool)
    sub_masks = {"smp": np.ones(N, dtype=bool)}
    with pytest.raises(ValueError):
        hm.fill_histograms(events, _Masks(cats), subsamples=_Masks(sub_masks), custom_fields=custom,
                           custom_weight={"x": weight}, metadata={})
