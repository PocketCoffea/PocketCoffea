import subprocess
import sys

CHECK = """
import pocket_coffea.parameters.defaults as defaults

def unavailable(*args, **kwargs):
    raise RuntimeError("default parameters read at import")

defaults.get_default_parameters = unavailable
import pocket_coffea.utils.plot_utils
import pocket_coffea.utils.cutflow_utils
"""


def test_plot_utils_imports_without_reading_default_parameters():
    # The API reference build (no /cvmfs) imports the module: it must not read
    # the default parameters, which need /cvmfs, at import time.
    result = subprocess.run([sys.executable, "-c", CHECK], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr[-2000:]
