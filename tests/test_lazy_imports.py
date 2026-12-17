"""Commands that need rucio, parsl, pyarrow or psutil for one option or function only can be imported,
and print their help, without them."""
import os
import subprocess
import sys
from pathlib import Path

import pytest

import pocket_coffea

PACKAGE = Path(pocket_coffea.__file__).parent


def run_without(hidden, code, **env):
    """Run ``code`` in a new interpreter in which the ``hidden`` packages cannot be imported."""
    code = f"import sys\nfor name in {hidden!r}: sys.modules[name] = None\n" + code
    env = {**os.environ, "PYTHONPATH": str(PACKAGE.parent), **env}
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env)


@pytest.mark.parametrize("hidden, module", [
    ("rucio", "scripts.check_jobs"),
    ("rucio", "scripts.dataset.dataset_query"),
    ("rucio", "scripts.rewrite_xrootd_site"),
    ("rucio", "executors.executors_lpc"),
    ("rucio", "utils.dataset"),
    ("rucio", "__main__"),
    ("pyarrow", "scripts.merge_columns"),
    ("psutil", "scripts.merge_outputs"),
])
def test_module_imports_without(hidden, module):
    result = run_without([hidden], f"import pocket_coffea.{module}")
    assert result.returncode == 0, result.stderr[-2000:]


@pytest.mark.parametrize("hidden, script", [
    ("rucio", "check_jobs.py"), ("parsl", "dataset/download.py")])
def test_script_prints_its_help_without(hidden, script):
    path = str(PACKAGE / "scripts" / script)
    result = run_without([hidden], f"import runpy; sys.argv = [{path!r}, '--help']\n"
                                   f"runpy.run_path({path!r}, run_name='__main__')")
    assert result.returncode == 0, result.stderr[-2000:]
    assert "usage:" in result.stdout.lower()


def test_missing_rucio_is_reported_when_it_is_needed():
    result = run_without(["rucio"], "from pocket_coffea.utils.rucio import get_rucio_client\nget_rucio_client('proxy')")
    assert result.returncode != 0
    assert "ModuleNotFoundError" in result.stderr and "rucio" in result.stderr


def test_rucio_home_is_set_only_when_rucio_is_used():
    """With a stub of rucio: the default is set when a client is opened, and a value of the user is kept."""
    code = """
import os, types
for name in ("rucio", "rucio.client", "rucio.common", "rucio.common.client"):
    sys.modules[name] = types.ModuleType(name)
sys.modules["rucio.client"].Client = lambda: os.environ["RUCIO_HOME"]
sys.modules["rucio.common.client"].detect_client_location = dict
from pocket_coffea.utils.rucio import get_rucio_client
print(os.environ.get("RUCIO_HOME"), get_rucio_client("proxy"))
"""
    env_home = os.environ.pop("RUCIO_HOME", None)
    try:
        assert run_without([], code).stdout.split() == ["None", "/cvmfs/cms.cern.ch/rucio/current"]
        assert run_without([], code, RUCIO_HOME="/mine").stdout.split() == ["/mine", "/mine"]
    finally:
        if env_home is not None:
            os.environ["RUCIO_HOME"] = env_home
