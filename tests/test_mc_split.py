"""Split of one MC sample between the years that use the same MC files (parameter `mc_split`).
Synthetic events, no network. Also runs as a script: python tests/test_mc_split.py"""
import awkward as ak
import numpy as np
from omegaconf import OmegaConf

from pocket_coffea.lib.cut_functions import mcSplit
from pocket_coffea.lib.mc_split import event_uniform, mc_split_fraction, mc_split_mask
from pocket_coffea.lib.weights.common.common import mc_split

N = 200_000
YEARS = ["2025", "2026"]
LUMI = {"2024": 100.0, "2025": 110.0, "2026": 26.0, "2027": 64.0}


def make_params(mc_split):
    return OmegaConf.create(
        {"mc_split": mc_split, "lumi": {"picobarns": {y: {"tot": v} for y, v in LUMI.items()}}}
    )


def make_events(n=N):
    rng = np.random.default_rng(1)
    return ak.Array({
        "event": rng.integers(0, 2**40, n),
        "luminosityBlock": rng.integers(1, 5000, n),
        "genWeight": rng.choice([-1.0, 1.0], n, p=[0.1, 0.9]) * 2.0,
    })


def test_event_uniform():
    events = make_events()
    u = event_uniform(events.event, events.luminosityBlock)
    assert np.all((u >= 0) & (u < 1))
    assert np.array_equal(u, event_uniform(events.event, events.luminosityBlock))  # deterministic
    # independent of the position of the event in the chunk
    assert np.array_equal(u[::-1], event_uniform(events.event[::-1], events.luminosityBlock[::-1]))
    counts = np.histogram(u, bins=20, range=(0, 1))[0]
    assert np.all(abs(counts - N / 20) < 5 * np.sqrt(N / 20))  # uniform


def test_mc_split_mask():
    events = make_events()
    params = make_params([["2022", "2023"], YEARS + ["2027"]])
    group = YEARS + ["2027"]
    masks = [mc_split_mask(events, y, params) for y in group]
    tot = sum(LUMI[y] for y in group)
    for y, m in zip(group, masks):
        assert abs(np.mean(m) - LUMI[y] / tot) < 0.005, (y, np.mean(m))
    assert np.all(np.sum(masks, axis=0) == 1)  # disjoint and complete
    # years in no group, and the default (no mc_split): no split
    assert mc_split_mask(events, "2024", params) is None
    assert mc_split_mask(events, "2025", make_params([])) is None
    assert mc_split_mask(events, "2025", OmegaConf.create({})) is None
    # years written as integers in the yaml file
    assert np.array_equal(mc_split_mask(events, "2025", make_params([[2025, 2026, 2027]])), masks[0])
    try:
        mc_split_mask(events, "2025", make_params([YEARS, ["2025", "2027"]]))
    except ValueError:
        pass
    else:
        raise AssertionError("a year in two groups must raise")


def test_mc_split_fraction():
    params = make_params([["2022", "2023"], YEARS + ["2027"]])
    tot = sum(LUMI[y] for y in YEARS + ["2027"])
    for y in YEARS + ["2027"]:
        assert np.isclose(mc_split_fraction(y, params), LUMI[y] / tot)
    assert np.isclose(sum(mc_split_fraction(y, params) for y in YEARS + ["2027"]), 1.0)
    assert mc_split_fraction("2024", params) == 1.0
    assert mc_split_fraction("2025", OmegaConf.create({})) == 1.0


def test_mc_split_cut():
    events = make_events()
    params = make_params([YEARS])
    kw = dict(processor_params=params, sample="s")
    for y in YEARS:
        m = mcSplit.get_mask(events, year=y, isMC=True, **kw)
        assert np.array_equal(m, mc_split_mask(events, y, params))
    # data, a year in no group, no mc_split: all the events pass
    assert np.all(mcSplit.get_mask(events, year="2025", isMC=False, **kw))
    assert np.all(mcSplit.get_mask(events, year="2024", isMC=True, **kw))
    assert np.all(mcSplit.get_mask(events, processor_params=make_params([]), sample="s",
                                   year="2025", isMC=True))


def test_mc_split_normalization():
    '''Cut + weight: the yield of each year is xsec * lumi(year) on average, as without the split.'''
    events = make_events()
    params = make_params([YEARS])
    sumw = ak.sum(events.genWeight)  # calculated before the skim, on all the events
    metadata = {"year": None}
    kept = []
    for y in YEARS:
        metadata["year"] = y
        m = mcSplit.get_mask(events, processor_params=params, year=y, sample="s", isMC=True)
        w = mc_split._function(params, metadata, events[m], None, None)
        assert np.allclose(w, 1 / mc_split_fraction(y, params))
        norm = ak.sum(events.genWeight[m] * w) / sumw
        assert abs(norm - 1) < 0.02, (y, norm)
        kept.append(m)
    assert np.all(np.sum(kept, axis=0) == 1)  # disjoint and complete
    metadata["year"] = "2024"
    assert np.all(mc_split._function(params, metadata, events, None, None) == 1)


if __name__ == "__main__":
    test_event_uniform()
    test_mc_split_mask()
    test_mc_split_fraction()
    test_mc_split_cut()
    test_mc_split_normalization()
    print("all ok")
