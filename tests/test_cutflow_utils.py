from pocket_coffea.utils.cutflow_utils import aggregate_by_sample


CUTFLOW = {
    "initial": {"d": 1000},
    "skim": {"d": 800},
    "presel": {"d": {"nominal": 600, "JES_TotalUp": 610}},
    "baseline": {"d": {"s": {"nominal": 400, "JES_TotalUp": 405}}},
}
METADATA = {"d": {"sample": "s", "year": "2018"}}


def test_presel_variation_dict_is_counted():
    out = aggregate_by_sample(CUTFLOW, ["presel"], METADATA)
    assert out["all"]["s"]["presel"] == 600


def test_all_steps_are_aggregated_with_the_nominal_variation():
    out = aggregate_by_sample(CUTFLOW, ["initial", "skim", "presel", "baseline"], METADATA)
    assert dict(out["all"]["s"]) == {"initial": 1000, "skim": 800, "presel": 600, "baseline": 400}


def test_advanced_example_of_the_cutflow_page_runs(tmp_path, monkeypatch):
    import re
    from pathlib import Path

    import matplotlib

    matplotlib.use("Agg")
    from coffea.util import save

    page = (Path(__file__).resolve().parent.parent / "docs/cutflow_plots.md").read_text()
    start = page.index("### Advanced Usage Examples")
    code = re.search(r"```python[ \t]*\n(.*?)```", page[start:], re.S).group(1)

    output = {
        "cutflow": {
            "presel": {"TT_2018": {"nominal": 600}},
            "category1": {"TT_2018": {"TT": {"nominal": 400}}},
            "category2": {"TT_2018": {"TT": {"nominal": 200}}},
        },
        "datasets_metadata": {"by_dataset": {"TT_2018": {"sample": "TT", "year": "2018"}}},
    }
    monkeypatch.chdir(tmp_path)
    save(output, "output_all.coffea")
    exec(code, {})
    assert list((tmp_path / "custom_plots").glob("*.pdf"))
