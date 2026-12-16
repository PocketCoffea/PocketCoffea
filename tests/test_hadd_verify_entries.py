"""hadd-skimmed-files must not record a group as merged when its output is short (BUG-022).

ROOT is not in the PocketCoffea image, so a stub ROOT module is used: an input "file" is a
text file holding its number of entries, and, like a real TChain, an input that does not
exist is skipped (ROOT only prints an error). The stub is installed in sys.modules for the
local path and written as ROOT.py on PYTHONPATH for the generated job scripts.
"""
import json
import os
import subprocess
import sys
import types

import pytest

STUB_ROOT = '''
import os

class _Tree:
    def __init__(self, n, outfile):
        self._n, self._outfile = n, outfile
    def GetEntries(self):
        return self._n
    def Write(self):
        with open(self._outfile, "w") as f:
            f.write(str(self._n))

class _File:
    current = None
    def __init__(self, path):
        self.path = path
        open(path, "w").close()
        _File.current = self
    def IsZombie(self):
        return False
    def Close(self):
        pass

class TChain:
    def __init__(self, name):
        self.files = []
    def Add(self, path):
        self.files.append(path)
        return 1
    def CloneTree(self, n):
        readable = [f for f in self.files if os.path.exists(f)]
        if not readable:
            return None
        n = sum(int(open(f).read()) for f in readable)
        return _Tree(n, _File.current.path)

class TFile:
    @staticmethod
    def Open(path, mode="READ"):
        return _File(path)
'''


@pytest.fixture
def stub_root(tmp_path, monkeypatch):
    stub_dir = tmp_path / "stub"
    stub_dir.mkdir()
    (stub_dir / "ROOT.py").write_text(STUB_ROOT)
    module = types.ModuleType("ROOT")
    exec(STUB_ROOT, module.__dict__)
    monkeypatch.setitem(sys.modules, "ROOT", module)
    return stub_dir


def _inputs(tmp_path, counts):
    paths = []
    for i, n in enumerate(counts):
        p = tmp_path / f"in_{i}.root"
        p.write_text(str(n))
        paths.append(str(p))
    return paths


def test_hadd_group_short_output_fails_and_is_removed(tmp_path, stub_root):
    from pocket_coffea.scripts.hadd_skimmed_files import do_hadd, hadd_group

    inputs = _inputs(tmp_path, [100, 100, 100])
    out = str(tmp_path / "out" / "merged.root")

    assert do_hadd((out, inputs, 300)) == (out, 0)
    assert open(out).read() == "300"
    os.remove(out)

    os.remove(inputs[1])  # ROOT skips it with a printed error, nothing raised
    assert do_hadd((out, inputs, 300)) == (out, 1)
    assert not os.path.exists(out)
    assert "expected 300" in hadd_group(out, inputs, 300)

    # No input readable: failure and no empty output left for the skip of a later run
    assert do_hadd((out, [str(tmp_path / "nope.root")], 100)) == (out, 1)
    assert not os.path.exists(out)


def _files_list(tmp_path, inputs, nevents):
    from coffea.util import save

    ds = "DY_2018"
    df = {
        "skimmed_files": {ds: inputs},
        "nskimmed_events": {ds: nevents},
        "datasets_metadata": {"by_dataset": {ds: {"sample": "DY", "isMC": "True", "size": "1000"}}},
        "cutflow": {"skim": {ds: sum(nevents)}, "initial": {ds: 1000}},
        "sum_genweights": {ds: 6000.0},
        "sum_genweights_skimmed": {ds: 600.0},
    }
    path = str(tmp_path / "output_total.coffea")
    save(df, path)
    return path


@pytest.mark.parametrize("missing_input", [False, True])
def test_command_skips_definition_and_exits_nonzero_on_failure(tmp_path, stub_root, monkeypatch, missing_input):
    from click.testing import CliRunner
    from pocket_coffea.scripts.hadd_skimmed_files import hadd_skimmed_files

    inputs = _inputs(tmp_path, [100] * 6)
    files_list = _files_list(tmp_path, inputs, [100] * 6)
    if missing_input:
        os.remove(inputs[2])
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)

    result = CliRunner().invoke(hadd_skimmed_files,
                                ["-fl", files_list, "-o", str(tmp_path / "hadd"), "-e", "250", "-s", "1"])

    definition = work / "skimmed_dataset_definition_hadd.json"
    outputs = sorted((tmp_path / "hadd" / "DY_2018").glob("*.root"))
    if missing_input:
        assert result.exit_code == 1, result.output
        assert not definition.exists()
        assert len(outputs) == 2  # the short group was removed
        assert "groups failed" in result.output
    else:
        assert result.exit_code == 0, result.output
        assert json.load(open(definition))["DY_2018"]["metadata"]["nevents"] == "600"
        assert len(outputs) == 3
    # The job scripts are written in both cases, for resubmission
    assert (work / "do_hadd_job_splitbyfile.py").exists()


def _run_script(stub_dir, cwd, *args):
    env = dict(os.environ, PYTHONPATH=str(stub_dir))
    return subprocess.run([sys.executable, *args], cwd=cwd, env=env, capture_output=True, text=True)


def test_generated_job_scripts_fail_on_short_output(tmp_path, stub_root, monkeypatch):
    from pocket_coffea.scripts.hadd_skimmed_files import _write_hadd_job_files

    inputs = _inputs(tmp_path, [100, 100, 100, 100])
    good, bad = str(tmp_path / "hadd" / "ds" / "ds_1.root"), str(tmp_path / "hadd" / "ds" / "ds_2.root")
    config = {"ds": {"files": {good: inputs[:2], bad: inputs[2:]},
                     "nevents_per_outfile": {good: 200, bad: 200}}}
    os.makedirs(os.path.dirname(good))  # the splitbyfile script does not create it
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    (work / "hadd.json").write_text(json.dumps(config))
    _write_hadd_job_files(config, 1)
    os.remove(inputs[3])

    for args in (["do_hadd_job_splitbyfile.py", "ds", bad], ["do_hadd_job.py", "ds"], ["do_hadd.py"]):
        r = _run_script(stub_root, work, *args)
        assert r.returncode == 1, (args, r.stdout, r.stderr)
        assert not os.path.exists(bad), args
        assert "expected 200" in r.stdout, args

    r = _run_script(stub_root, work, "do_hadd_job_splitbyfile.py", "ds", good)
    assert r.returncode == 0, r.stdout + r.stderr
    assert open(good).read() == "200"


# Added to the stub: a worker takes a moment to exit, whether it or its parent imported ROOT,
# so a pool that is not closed and joined always kills it before it flushes its messages
# (else it is a race).
SLOW_EXIT = """
import time
from multiprocessing import util
def _slow_exit(_=None):
    util.Finalize(None, time.sleep, (0.5,), exitpriority=0)
_slow_exit()
util.register_after_fork(_slow_exit, _slow_exit)
"""


def test_worker_messages_are_not_lost(tmp_path, stub_root, monkeypatch):
    """The reason of a failure, printed by a pool worker, reaches a redirected output."""
    from pocket_coffea.scripts.hadd_skimmed_files import _write_hadd_job_files

    (stub_root / "ROOT.py").write_text(STUB_ROOT + SLOW_EXIT)
    inputs = _inputs(tmp_path, [100, 100])
    files_list = _files_list(tmp_path, inputs, [100, 100])
    os.remove(inputs[1])
    out = str(tmp_path / "hadd" / "ds" / "ds_1.root")
    config = {"ds": {"files": {out: inputs}, "nevents_per_outfile": {out: 200}}}
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    (work / "hadd.json").write_text(json.dumps(config))
    _write_hadd_job_files(config, 1)

    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    path = os.pathsep.join([str(stub_root), repo, os.environ.get("PYTHONPATH", "")])
    command = ["-c", "from pocket_coffea.scripts.hadd_skimmed_files import hadd_skimmed_files as h; h()",
               "-fl", files_list, "-o", str(tmp_path / "hadd2"), "-e", "250", "-s", "1"]
    for args in (["do_hadd.py"], command):
        r = _run_script(path, work, *args)
        assert r.returncode == 1, (args, r.stdout, r.stderr)
        assert "expected 200" in r.stdout, (args, r.stdout, r.stderr)
