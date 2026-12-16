'''Several file formats in one run of `make-plots` and `plot-cutflow`.'''
import hist
import numpy as np
import pytest
from click.testing import CliRunner
from coffea.util import save
from omegaconf import OmegaConf

from pocket_coffea.parameters.defaults import get_default_parameters
from pocket_coffea.scripts.plot.make_plots import make_plots
from pocket_coffea.scripts.plot.plot_cutflow import plot_cutflow

YEAR = "2018"


def mc_hist(scale):
    h = hist.Hist(
        hist.axis.StrCategory(["SR"], name="cat"),
        hist.axis.StrCategory(["nominal", "jesUp", "jesDown"], name="variation"),
        hist.axis.Regular(4, 0, 4, name="nJets", label="$N_{jets}$"),
        storage=hist.storage.Weight(),
    )
    x = np.array([0.5, 1.5, 1.5, 2.5, 3.5])
    for variation, factor in (("nominal", 1.0), ("jesUp", 1.1), ("jesDown", 0.9)):
        h.fill(cat="SR", variation=variation, nJets=x, weight=scale * factor)
    return h


def data_hist():
    h = hist.Hist(
        hist.axis.StrCategory(["SR"], name="cat"),
        hist.axis.Regular(4, 0, 4, name="nJets", label="$N_{jets}$"),
        storage=hist.storage.Weight(),
    )
    h.fill(cat="SR", nJets=np.repeat([0.5, 1.5, 2.5, 3.5], [30, 60, 28, 33]))
    return h


@pytest.fixture(scope="module")
def input_dir(tmp_path_factory):
    '''A small merged output with two simulated samples and one of data.'''
    path = tmp_path_factory.mktemp("plot_formats")
    samples = {"TT": "True", "DY": "True", "DATA": "False"}
    output = {
        "variables": {
            "nJets": {
                "TT": {"TT_2018": mc_hist(20.0)},
                "DY": {"DY_2018": mc_hist(10.0)},
                "DATA": {"DATA_2018": data_hist()},
            }
        },
        "datasets_metadata": {
            "by_datataking_period": {YEAR: {s: [f"{s}_2018"] for s in samples}},
            "by_dataset": {
                f"{s}_2018": {"sample": s, "year": YEAR, "isMC": is_mc}
                for s, is_mc in samples.items()
            },
        },
        "cutflow": {
            "initial": {f"{s}_2018": 100 for s in samples},
            "SR": {f"{s}_2018": {s: {"nominal": 50}} for s in samples},
        },
        "sumw": {"SR": {"TT_2018": {"TT": {"nominal": 12.5}}}},
    }
    style = OmegaConf.to_container(get_default_parameters()["plotting_style"], resolve=True)
    save(output, str(path / "output_merged.coffea"))
    OmegaConf.save(OmegaConf.create({"plotting_style": style}), path / "parameters_dump.yaml")
    return path


def run(command, *args):
    result = CliRunner().invoke(command, [str(a) for a in args])
    assert result.exit_code == 0, result.output
    return result


def files(folder):
    return {str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_file()}


@pytest.mark.parametrize(
    "options, plots",
    [
        ([], ["SR/nJets_2018_SR"]),
        (["--log-y"], ["SR/logy_nJets_2018_SR"]),
        (["--compare"], ["SR/nJets_2018_SR"]),
        (["--systematics-shifts", "-os", "jes"], ["SR/jes/nJets_2018_SR_jes"]),
    ],
)
def test_make_plots_several_formats(input_dir, tmp_path, options, plots):
    def make(out, formats):
        run(make_plots, "-inp", input_dir, "-o", tmp_path / out, "-j", 1, "--format", formats, *options)
        return files(tmp_path / out)

    both = make("both", "png, pdf")
    assert {f"{p}.{fmt}" for p in plots for fmt in ("png", "pdf")} <= both
    # the same plots as one run per format
    single = make("pdf", "pdf"), make("png", "png")
    assert both == single[0] | single[1]
    # saving another format does not change the figure
    reverse = make("reverse", "pdf,png")
    assert reverse == both
    for p in plots:
        expected = (tmp_path / "png" / f"{p}.png").read_bytes()
        assert (tmp_path / "both" / f"{p}.png").read_bytes() == expected
        assert (tmp_path / "reverse" / f"{p}.png").read_bytes() == expected


def test_plot_cutflow_several_formats(input_dir, tmp_path):
    def make(out, formats):
        result = run(
            plot_cutflow, "-i", input_dir / "output_merged.coffea", "-o", tmp_path / out,
            "--output-format", formats,
        )
        return files(tmp_path / out), result.output

    both, printed = make("both", "png,pdf")
    png, _ = make("png", "png")
    assert png and all(f.endswith(".png") for f in png)
    assert both == png | {f[:-4] + ".pdf" for f in png}
    # every file is listed
    assert all(str(tmp_path / "both" / f) in printed for f in both)


@pytest.mark.parametrize("formats", ["png,notaformat", ","])
@pytest.mark.parametrize(
    "command, option", [(make_plots, "--format"), (plot_cutflow, "--output-format")]
)
def test_wrong_format_is_refused_before_plotting(tmp_path, command, option, formats):
    args = ["-i", str(tmp_path / "missing.coffea"), option, formats]
    result = CliRunner().invoke(command, args)
    assert result.exit_code == 2
    assert "Unknown plot format" in result.output
