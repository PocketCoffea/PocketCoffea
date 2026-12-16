"""`prepare` writes the manual jobs and describes them, without submitting them (offline)."""
import json
import os
import stat
import subprocess
from pathlib import Path

import click
import cloudpickle
import pytest
import yaml

from pocket_coffea.executors import executors_manual_jobs
from pocket_coffea.executors.executors_manual_jobs import ExecutorFactoryManualABC, PrepareOnlyExecutorFactory
from pocket_coffea.scripts import check_jobs

FILESETS = {
    "TT_2018": {"files": [f"TT{i}.root" for i in range(4)],
                "metadata": {"nevents": "4000", "sample": "TT", "year": "2018"}},
    "DY_2018": {"files": ["DY0.root"], "metadata": {"nevents": "1000", "sample": "DY", "year": "2018"}},
}
# two jobs of TT and one of DY
OPTIONS = {
    "max-events-per-job": {"default": 2000},
    "chunksize": {"TT": 50, "default": 100},
    "cores-per-worker": 2,
    "ignore-grid-certificate": True,
    "skip-bad-files": True,
}
SITE_OPTIONS = {
    "lxplus": {"queue": "espresso", "eos-prefix": "root://eosuser.cern.ch/", "split-by-category": False,
               "worker-image": "image", "mem-per-worker": "2GB", "retries": 1},
    "rubin": {"worker-image": "image", "mem-per-worker": "2GB", "max-run-time": 60, "max-retries": 1,
              "notify-user": "nobody"},
}


class FakeConfig:
    def __init__(self, filesets, do_postprocessing=True):
        self.filesets = filesets
        self.do_postprocessing = do_postprocessing
        self.columns = {}
        self.workflow_options = {}

    def clone(self):
        return FakeConfig({}, self.do_postprocessing)

    def set_filesets_manually(self, filesets):
        self.filesets = filesets


def make_factory(site, tmp_path, monkeypatch, **options):
    """The factory, with a condor_submit and a proxy copy that fail the test"""

    def forbidden(*args, **kwargs):
        raise AssertionError(f"prepare must not run {args}")

    options = {**OPTIONS, "jobs-dir": str(tmp_path), **options}
    if site == "external":
        factory = PrepareOnlyExecutorFactory(options, str(tmp_path / "out"))
    else:
        module = pytest.importorskip(f"pocket_coffea.executors.executors_{site}")
        factory = module.get_executor_factory(
            "condor", run_options={**SITE_OPTIONS[site], **options}, outputdir=str(tmp_path / "out"))
        monkeypatch.setattr(module.subprocess, "run", forbidden)
    monkeypatch.setattr(os, "system", forbidden)
    return factory


@pytest.mark.parametrize("site", ["external", "lxplus", "rubin"])
def test_prepare_writes_the_jobs_and_submits_nothing(site, tmp_path, monkeypatch):
    config = FakeConfig(FILESETS)
    environment = dict(os.environ)
    jobs = make_factory(site, tmp_path, monkeypatch).prepare(config, FILESETS, str(tmp_path / "out"))
    jobs_dir = tmp_path / "job"

    assert [list(job.fileset) for job in jobs] == [["TT_2018"], ["TT_2018"], ["DY_2018"]]
    assert [job.chunksize for job in jobs] == [50, 50, 100]
    for i, job in enumerate(jobs):
        assert job.index == i
        assert job.script == str(jobs_dir / "job.sh")
        assert job.output_file == str(tmp_path / "out" / f"output_job_{i}.coffea")
        assert job.arguments[:2] == (str(i), f"fileset_job_{i}.json")
        assert json.loads((jobs_dir / job.arguments[1]).read_text()) == job.fileset
        assert {Path(path).name for path in job.input_files} == {
            "job.sh", "configurator_jobs.pkl", "inner_run_options.yaml", f"fileset_job_{i}.json"}
        assert all(os.path.isfile(path) for path in job.input_files)
    assert not list(jobs_dir.glob("*.idle"))
    assert dict(os.environ) == environment

    # the jobs don't postprocess, and the configurator of the caller is left as it was
    with open(jobs_dir / "configurator_jobs.pkl", "rb") as f:
        shared = cloudpickle.load(f)
    assert (shared.do_postprocessing, shared.filesets) == (False, {})
    assert (config.do_postprocessing, config.filesets) == (True, FILESETS)
    assert check_jobs.load_current_contract(jobs_dir)[3].keys() == {"0", "1", "2"}


@pytest.mark.parametrize("site", ["lxplus", "rubin"])
def test_prepared_jobs_agree_with_the_submit_file(site, tmp_path, monkeypatch):
    jobs = make_factory(site, tmp_path, monkeypatch).prepare(FakeConfig(FILESETS), FILESETS, str(tmp_path / "out"))
    submit = dict(line.split(" = ", 1) for line in (tmp_path / "job" / "jobs_all.sub").read_text().splitlines()
                  if " = " in line)
    for job in jobs:
        arguments, files = (
            submit[key].replace("$(ProcId)", str(job.index)).replace("$(chunksize)", str(job.chunksize))
            for key in ("arguments", "transfer_input_files"))
        assert tuple(arguments.split()) == job.arguments
        assert tuple(files.split(",")) == job.input_files


def test_proxy_is_located_but_not_copied(tmp_path, monkeypatch):
    monkeypatch.setattr(executors_manual_jobs, "get_proxy_path", lambda: "/tmp/placeholder")
    monkeypatch.setenv("HOME", "/home/me")
    factory = make_factory("external", tmp_path, monkeypatch, **{"ignore-grid-certificate": False})
    jobs = factory.prepare(FakeConfig(FILESETS), FILESETS, str(tmp_path / "out"))
    assert all("/home/me/placeholder" in job.input_files for job in jobs)
    assert "export X509_USER_PROXY=/home/me/placeholder" in (tmp_path / "job" / "job.sh").read_text()


def test_submit_sets_up_before_the_jobs_are_written(tmp_path):
    calls = []

    class Factory(PrepareOnlyExecutorFactory):
        def setup(self):
            calls.append("setup")

        def write_job_files(self):
            calls.append("write")

        def submit_jobs(self, jobs):
            calls.append(("submit", len(jobs)))

    factory = Factory({**OPTIONS, "jobs-dir": str(tmp_path)}, str(tmp_path))
    assert calls == []
    factory.submit(FakeConfig(FILESETS), FILESETS, str(tmp_path))
    assert calls == ["setup", "write", ("submit", 3)]


def test_executor_that_writes_its_files_in_submit_jobs(tmp_path):
    """Executors written before `prepare`: they still submit, and refuse to prepare."""
    submitted = []

    class OldFactory(ExecutorFactoryManualABC):
        def get(self):
            pass

        def prepare_jobs(self, splits):
            return splits

        def submit_jobs(self, jobs):
            submitted.extend(jobs)

    options = {**OPTIONS, "jobs-dir": str(tmp_path)}
    factory = OldFactory(options, str(tmp_path))
    with pytest.raises(NotImplementedError, match="OldFactory cannot prepare"):
        factory.prepare(FakeConfig(FILESETS), FILESETS, str(tmp_path))
    factory.setup = lambda: None
    factory.submit(FakeConfig(FILESETS), FILESETS, str(tmp_path))
    assert len(submitted) == 3


@pytest.mark.parametrize("succeeds", [True, False])
def test_prepared_job_runs_outside_condor(succeeds, tmp_path, monkeypatch):
    """Run the script as another batch system would, with a stand-in for `pocket-coffea run`."""
    monkeypatch.setenv("PYTHONPATH", "/nonexistent")  # the script then calls `pocket-coffea run`
    job = make_factory("external", tmp_path, monkeypatch).prepare(
        FakeConfig(FILESETS), FILESETS, str(tmp_path / "out"))[2]
    monkeypatch.undo()

    bin_dir, work = tmp_path / "bin", tmp_path / "work"
    bin_dir.mkdir()
    work.mkdir()
    command = bin_dir / "pocket-coffea"
    command.write_text("#!/bin/bash\n" + (
        'mkdir -p output; echo "$@" > output/output_all.coffea\n' if succeeds else "exit 1\n"))
    command.chmod(command.stat().st_mode | stat.S_IEXEC)
    for path in job.input_files:
        (work / Path(path).name).write_bytes(Path(path).read_bytes())
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}
    env.pop("_CONDOR_SCRATCH_DIR", None)
    subprocess.run(["bash", job.script, *job.arguments], cwd=work, env=env, timeout=60)

    flags = {path.suffix for path in (tmp_path / "job").glob("job_2.*")}
    assert flags == ({".done"} if succeeds else {".failed"})
    assert os.path.exists(job.output_file) == succeeds
    if succeeds:
        arguments = Path(job.output_file).read_text()
        assert "--fileset fileset_job_2.json" in arguments and "--chunksize 100" in arguments
        assert "--executor futures --scaleout 2" in arguments


@pytest.mark.parametrize("option", [{"resubmit": True}, {"recreate": "auto"}, {"split_jobs": "all"}])
def test_check_jobs_does_not_resubmit_external_jobs(option, tmp_path, monkeypatch):
    make_factory("external", tmp_path, monkeypatch).prepare(FakeConfig(FILESETS), FILESETS, str(tmp_path / "out"))
    run = check_jobs._with_check_jobs_lock(lambda **kwargs: pytest.fail("must not go on"))
    with pytest.raises(click.UsageError, match="submitted by something else"):
        run(jobs_folder=str(tmp_path / "job"), **option)
    assert not (tmp_path / "job" / check_jobs.LOCK_FILENAME).exists()


def test_check_jobs_shows_external_jobs(tmp_path, monkeypatch):
    from click.testing import CliRunner

    make_factory("external", tmp_path, monkeypatch).prepare(FakeConfig(FILESETS), FILESETS, str(tmp_path / "out"))
    assert yaml.safe_load((tmp_path / "job" / "jobs_config.yaml").read_text())["submission"]["executor"] == "external"
    for i in range(3):
        (tmp_path / "job" / f"job_{i}.done").touch()
    monkeypatch.undo()
    result = CliRunner().invoke(check_jobs.check_jobs, ["-j", str(tmp_path / "job"), "--once"])
    assert result.exit_code == 0, result.output
    assert "All jobs are completed" in result.output
