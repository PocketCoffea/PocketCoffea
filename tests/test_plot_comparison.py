"""Shape comparison plots (make-plots --compare), on a synthetic simulation-only output."""
import matplotlib

matplotlib.use("Agg")

import hist  # noqa: E402
import numpy as np  # noqa: E402
import pytest  # noqa: E402


@pytest.fixture
def shape(tmp_path):
    from omegaconf import OmegaConf

    from pocket_coffea.parameters import defaults
    from pocket_coffea.utils.plot_utils import Shape

    try:
        style = defaults.get_default_parameters()["plotting_style"]
    except FileNotFoundError as err:
        pytest.skip(f"default parameters not available: {err}")
    style = OmegaConf.to_container(style, resolve=True)
    h_dict = {}
    metadata = {"by_datataking_period": {"2018": {}}, "by_dataset": {}}
    for sample in ["TTToSemiLeptonic", "TTTo2L2Nu"]:
        dataset = f"{sample}_2018"
        h = hist.Hist(
            hist.axis.StrCategory(["baseline"], name="cat"),
            hist.axis.StrCategory(["nominal"], name="variation"),
            hist.axis.Regular(10, 0, 100, name="x", label="x"),
            storage=hist.storage.Weight(),
        )
        h.fill(cat="baseline", variation="nominal", x=np.random.default_rng(1).uniform(0, 100, 50))
        h_dict[sample] = {dataset: h}
        metadata["by_datataking_period"]["2018"][sample] = {dataset}
        metadata["by_dataset"][dataset] = {"sample": sample, "year": "2018", "isMC": "True"}
    (tmp_path / "baseline").mkdir()
    return Shape(h_dict, metadata["by_dataset"], "x", str(tmp_path), style, has_mcstat=False, verbose=0)


def test_compare_without_ratio_does_not_crash(shape):
    shape.plot_comparison_all(ratio=False, save=True)


def test_compare_with_ratio_and_no_reference_removes_the_ratio_panel(shape):
    shape.define_figure(True)
    shape.plot_comparison("baseline", ratio=True)
    assert len(shape.fig.axes) == 1
