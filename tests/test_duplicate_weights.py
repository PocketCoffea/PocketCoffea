"""A weight named in two places of the weights configuration that apply to the
same events must be refused, not multiplied in twice (BUG-200, issue #366)."""
import numpy as np
import awkward as ak
import pytest

from pocket_coffea.lib.weights import WeightLambda
from pocket_coffea.lib.weights.weights_manager import WeightsManager
from pocket_coffea.utils.configurator import Configurator

CATEGORIES = ["SR", "CR"]

pileup = WeightLambda.wrap_func(
    "duptest_pu", lambda p, m, e, s, v: [np.full(s, 0.9), np.full(s, 1.0), np.full(s, 0.8)],
    has_variations=True)
other = WeightLambda.wrap_func(
    "duptest_other", lambda p, m, e, s, v: np.full(s, 0.5), isMC_only=False)


def _configurator(subsamples=None):
    """A Configurator with only what load_weights_config reads.

    subsamples: {sample: [subsample, ...]}
    """
    subsamples = subsamples or {}
    config = Configurator.__new__(Configurator)
    config.samples = ["TT", "DY", "DATA"]
    config.samples_metadata = {"TT": {"isMC": True}, "DY": {"isMC": True}, "DATA": {"isMC": False}}
    config.subsamples_list = [sub for subs in subsamples.values() for sub in subs]
    config.subsamples_reversed_map = {sub: s for s, subs in subsamples.items() for sub in subs}
    config.available_weights = {"duptest_pu": pileup, "duptest_other": other}
    config.requested_weights = []
    config.weights_config = {
        s: {
            "inclusive": [],
            "bycategory": {c: [] for c in CATEGORIES},
            "is_split_bycat": False,
            "by_subsample": {
                sub: {"inclusive": [], "bycategory": {c: [] for c in CATEGORIES}, "is_split_bycat": False}
                for sub in subsamples.get(s, [])
            },
        }
        for s in config.samples
    }
    return config


def test_common_inclusive_and_bysample_inclusive():
    config = _configurator()
    with pytest.raises(ValueError, match=r"'duptest_pu'.*sample 'TT'"):
        config.load_weights_config({
            "common": {"inclusive": ["duptest_pu"]},
            "bysample": {"TT": {"inclusive": ["duptest_pu"]}},
        })


def test_common_bycategory_and_bysample_inclusive():
    config = _configurator()
    with pytest.raises(ValueError, match=r"'duptest_pu'.*sample 'TT'"):
        config.load_weights_config({
            "common": {"inclusive": [], "bycategory": {"SR": ["duptest_pu"]}},
            "bysample": {"TT": {"inclusive": ["duptest_pu"]}},
        })


def test_common_bycategory_and_bysample_bycategory_same_category():
    config = _configurator()
    with pytest.raises(ValueError, match=r"'duptest_pu'.*sample 'TT'"):
        config.load_weights_config({
            "common": {"inclusive": [], "bycategory": {"SR": ["duptest_pu"]}},
            "bysample": {"TT": {"bycategory": {"SR": ["duptest_pu"]}}},
        })


def test_same_weight_twice_in_one_list():
    config = _configurator()
    with pytest.raises(ValueError, match=r"'duptest_pu'"):
        config.load_weights_config({"common": {"inclusive": ["duptest_pu", "duptest_pu"]}})


def test_sample_inclusive_and_subsample_inclusive():
    config = _configurator({"TT": ["TT__bb", "TT__ll"]})
    with pytest.raises(ValueError, match=r"'duptest_pu'.*subsample 'TT__bb' of sample 'TT'"):
        config.load_weights_config({
            "common": {"inclusive": ["duptest_pu"]},
            "bysample": {"TT__bb": {"inclusive": ["duptest_pu"]}},
        })


def test_sample_bycategory_and_subsample_bycategory():
    config = _configurator({"TT": ["TT__bb"]})
    with pytest.raises(ValueError, match=r"'duptest_pu'.*subsample 'TT__bb'"):
        config.load_weights_config({
            "common": {"inclusive": []},
            "bysample": {"TT": {"bycategory": {"CR": ["duptest_pu"]}},
                         "TT__bb": {"bycategory": {"CR": ["duptest_pu"]}}},
        })


@pytest.mark.parametrize("wcfg", [
    # different categories never apply to the same events
    {"common": {"inclusive": [], "bycategory": {"SR": ["duptest_pu"]}},
     "bysample": {"TT": {"bycategory": {"CR": ["duptest_pu"]}}}},
    # different samples
    {"common": {"inclusive": ["duptest_other"]},
     "bysample": {"TT": {"inclusive": ["duptest_pu"]}, "DY": {"inclusive": ["duptest_pu"]}}},
    # different subsamples of one sample
    {"common": {"inclusive": ["duptest_other"]},
     "bysample": {"TT__bb": {"inclusive": ["duptest_pu"]}, "TT__ll": {"inclusive": ["duptest_pu"]}}},
])
def test_valid_configurations_load(wcfg):
    config = _configurator({"TT": ["TT__bb", "TT__ll"]})
    config.load_weights_config(wcfg)


def test_mc_only_weight_skipped_for_data_is_not_a_duplicate():
    # MC-only weights are not added to data, so naming one for a data sample
    # too must not be reported.
    pileup_mc = WeightLambda.wrap_func(
        "duptest_mconly", lambda p, m, e, s, v: np.ones(s), isMC_only=True)
    config = _configurator()
    config.available_weights = {"duptest_mconly": pileup_mc, "duptest_other": other}
    config.load_weights_config({
        "common": {"inclusive": ["duptest_mconly", "duptest_other"]},
        "bysample": {"DATA": {"inclusive": ["duptest_mconly"]}},
    })
    assert config.weights_config["DATA"]["inclusive"] == ["duptest_other"]


def test_weights_manager_refuses_duplicate():
    # A configuration that skipped the Configurator check (e.g. a saved .pkl
    # made before it) is refused by the WeightsManager too.
    conf = {"inclusive": ["duptest_pu"], "bycategory": {"SR": ["duptest_pu"]}, "is_split_bycat": True,
            "by_subsample": {}}
    with pytest.raises(ValueError, match=r"'duptest_pu'.*sample 'TT'"):
        WeightsManager({}, conf, [pileup], {"sample": "TT", "dataset": "d", "year": "y", "isMC": True})


def test_weights_manager_single_weight_applied_once():
    conf = {"inclusive": ["duptest_pu"], "bycategory": {"SR": []}, "is_split_bycat": False, "by_subsample": {}}
    wm = WeightsManager({}, conf, [pileup], {"sample": "TT", "dataset": "d", "year": "y", "isMC": True})
    wm.compute(ak.Array(np.zeros(3)), 3)
    assert np.allclose(wm.get_weight("SR"), 0.9)
