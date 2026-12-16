"""`samples_groups` neither counts a sample twice nor drops one from the plot."""
import matplotlib

matplotlib.use("Agg")

import hist  # noqa: E402
import numpy as np  # noqa: E402
import pytest  # noqa: E402

CONTENTS = {"TT": [10, 20, 30], "DY": [6, 2, 4], "VV": [4, 4, 1]}
TOTAL = np.sum(list(CONTENTS.values()), axis=0)


@pytest.fixture
def make_shape(tmp_path):
    from omegaconf import OmegaConf

    from pocket_coffea.parameters import defaults
    from pocket_coffea.utils.plot_utils import Shape

    try:
        style = defaults.get_default_parameters()["plotting_style"]
    except FileNotFoundError as err:
        pytest.skip(f"default parameters not available: {err}")
    style = OmegaConf.to_container(style, resolve=True)

    def make(**options):
        h_dict, metadata = {}, {}
        for sample, content in CONTENTS.items():
            h = hist.Hist(
                hist.axis.StrCategory(["SR"], name="cat"),
                hist.axis.StrCategory(["nominal"], name="variation"),
                hist.axis.Regular(3, 0, 30, name="x", label="x"),
                storage=hist.storage.Weight(),
            )
            h.fill(cat="SR", variation="nominal", x=[5, 15, 25], weight=content)
            h_dict[sample] = {f"{sample}_2018": h}
            metadata[f"{sample}_2018"] = {"sample": sample, "year": "2018", "isMC": "True"}
        return Shape(h_dict, metadata, "x", str(tmp_path), {**style, **options}, has_mcstat=False, verbose=0)

    return make


def content(shape, sample):
    return shape.h_dict[sample][{"cat": "SR", "variation": "nominal"}].values()


@pytest.mark.parametrize(
    "groups",
    [
        {"all": ["TT", "DY", "VV"]},
        {"bkg": ["DY", "VV"]},
        # the name of a member, or of a sample that is in another group
        {"TT": ["TT", "DY"]},
        {"TT": ["DY", "VV"], "top": ["TT"]},
        # in two groups, or the name of a group without samples, but nothing to count
        {"bkg": ["DY", "missing"], "other": ["VV", "missing"]},
        {"TT": ["missing"], "bkg": ["DY", "VV"]},
    ],
)
def test_grouping_keeps_the_total(make_shape, groups):
    shape = make_shape(samples_groups=groups)
    assert np.array_equal(sum(content(shape, s) for s in shape.samples_mc), TOTAL)


def test_sample_in_two_groups_raises(make_shape):
    with pytest.raises(ValueError, match="`TT` is in two groups.*`top` and `bkg`"):
        make_shape(samples_groups={"top": ["TT"], "bkg": ["TT", "DY"]})


def test_group_named_like_an_ungrouped_sample_raises(make_shape):
    with pytest.raises(ValueError, match="group `TT` .*name of a sample"):
        make_shape(samples_groups={"TT": ["DY", "VV"]})


@pytest.mark.parametrize("selection", [{"only_samples": ["bkg"]}, {"exclude_samples": ["top", "VV"]}])
def test_overlapping_groups_are_accepted_if_one_is_plotted(make_shape, selection):
    shape = make_shape(samples_groups={"top": ["TT"], "bkg": ["TT", "DY"]}, **selection)
    assert shape.samples_mc == ["bkg"]
    assert np.array_equal(content(shape, "bkg"), np.add(CONTENTS["TT"], CONTENTS["DY"]))
