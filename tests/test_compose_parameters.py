import re
from pathlib import Path

from pocket_coffea.parameters.defaults import compose_parameters_from_files


def test_compose_parameters_from_files_merges_in_order(tmp_path):
    first = tmp_path / "a.yaml"
    second = tmp_path / "b.yaml"
    first.write_text("triggers:\n  '2018': [HLT_IsoMu24]\nlumi:\n  '2018': 59.8\n")
    second.write_text("triggers:\n  '2017': [HLT_IsoMu27]\nleptons:\n  pt_min: 25\n")

    params = compose_parameters_from_files(str(first), str(second))

    assert list(params.triggers["2018"]) == ["HLT_IsoMu24"]
    assert list(params.triggers["2017"]) == ["HLT_IsoMu27"]
    assert params.lumi["2018"] == 59.8
    assert params.leptons.pt_min == 25


def test_compose_parameters_from_files_without_update_replaces(tmp_path):
    first = tmp_path / "a.yaml"
    second = tmp_path / "b.yaml"
    first.write_text("triggers:\n  '2018': [HLT_IsoMu24]\n")
    second.write_text("triggers:\n  '2017': [HLT_IsoMu27]\n")

    params = compose_parameters_from_files(str(first), str(second), update=False)

    assert "2018" not in params.triggers


def test_yaml_loading_example_of_the_parameters_page_runs(tmp_path, monkeypatch):
    page = (Path(__file__).resolve().parent.parent / "docs/parameters.md").read_text()
    start = page.index("Parameters set can also be loaded directly from yaml files")
    code = re.search(r"```python[ \t]*\n(.*?)```", page[start:], re.S).group(1)

    monkeypatch.chdir(tmp_path)
    (tmp_path / "params").mkdir()
    for name in ["params/triggers.yaml", "params/leptons.yaml", "pileup.yaml", "event_flags.yaml", "lumi.yaml"]:
        (tmp_path / name).write_text(f"{name.split('/')[-1][:-5]}: 1\n")
    exec(code, {})
