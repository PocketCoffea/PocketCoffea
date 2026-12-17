"""jobs_config.yaml holds the file list of every job: it must be read with the C
loader of PyYAML, the pure-python one takes seconds for a few thousand jobs."""
import json

import pytest
import yaml

from pocket_coffea.scripts import check_jobs
from pocket_coffea.scripts.merge_outputs import merge_outputs
from pocket_coffea.utils.job_progress import load_job_to_group_map


@pytest.fixture
def jobs_dir(tmp_path, monkeypatch):
    config = {
        "job_name": "test", "job_dir": str(tmp_path), "output_dir": str(tmp_path),
        "split_by_category": False,
        "submission": {"format_version": 1, "executor": "condor@rubin",
                       "requires_grid_certificate": False, "proxy_transfer_path": None,
                       "proxy_source": None},
        "jobs_list": {
            f"job_{i}": {
                "filesets": {"DY_2022": {
                    "files": [f"root://site//store/DY/{i}.root"],
                    "metadata": {"sample": "DY", "year": "2022_preEE", "nevents": "1000",
                                 "isMC": "True", "xsec": 6345.99}}},
                "output_file": str(tmp_path / f"output_job_{i}.coffea"),
            } for i in range(3)},
    }
    (tmp_path / "jobs_config.yaml").write_text(yaml.dump(config))
    (tmp_path / "job_state.json").write_text(json.dumps({
        str(i): {"chunksize": 100, "request_cpus": 1, "request_memory": "2GB", "resubmissions": 0}
        for i in range(3)}))
    for i in range(3):
        (tmp_path / f"fileset_job_{i}.json").write_text("{}")
    for name in ("job.sh", "inner_run_options.yaml", "resubmit.sub"):
        (tmp_path / name).write_text("")

    def pure_python_loader(*args, **kwargs):
        raise AssertionError("jobs_config.yaml read with the pure-python YAML loader")
    monkeypatch.setattr(yaml, "safe_load", pure_python_loader)
    return tmp_path, config


def test_loader_is_the_c_one_and_gives_the_same_content(jobs_dir):
    from pocket_coffea.utils import job_split
    folder, config = jobs_dir
    assert job_split.load_jobs_config(folder / "jobs_config.yaml") == config
    if yaml.__with_libyaml__:
        assert job_split._Loader is yaml.CSafeLoader


def test_check_jobs_contract(jobs_dir):
    folder, config = jobs_dir
    assert check_jobs.load_current_contract(folder)[1] == config


def test_check_jobs_progress_groups(jobs_dir):
    folder, _ = jobs_dir
    jobs = ["job_0", "job_1", "job_2"]
    assert load_job_to_group_map(folder) == ({"DY": jobs}, {"DY_2022": jobs})


def test_merge_outputs_jobs_config(jobs_dir, capsys):
    """Excluding the only sample stops the merge right after the file is read."""
    folder, _ = jobs_dir
    with pytest.raises(SystemExit):
        merge_outputs([], None, jobs_config=str(folder), exclude_samples=["DY"])
    assert "No jobs left" in capsys.readouterr().out
