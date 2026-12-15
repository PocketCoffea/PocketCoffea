import pytest
import uproot
from tests.utils import XROOTD_TIMEOUT
from tests.file_cache import ENV_VAR, install_from_environment

from pocket_coffea.lib.calibrators.calibrator import Calibrator
from pocket_coffea.lib.weights.weights import WeightWrapper

# Import every library module that registers weights or calibrators before the first
# test, so that _restore_class_registries keeps them. If one of these modules were
# imported for the first time inside a test, the restore would drop its classes, and
# Python does not import the module again: later tests would fail with
# "Weight with name genWeight not found". Add new registering modules here.
import pocket_coffea.lib.weights.common.common  # noqa: E402,F401
import pocket_coffea.lib.weights.common.weights_run2_UL  # noqa: E402,F401
import pocket_coffea.lib.calibrators.common.common  # noqa: E402,F401
import pocket_coffea.lib.calibrators.legacy.legacy_calibrators  # noqa: E402,F401

# Default for every uproot.open / NanoEventsFactory.from_root that does not pass its own timeout
uproot.reading.open.defaults["timeout"] = XROOTD_TIMEOUT


@pytest.fixture(autouse=True)
def _restore_class_registries():
    """Restore the global weight and calibrator registries after each test.

    ``load_config`` executes the config file again on every call, so a config
    that defines a ``WeightLambda`` or a ``Calibrator`` registers its name again.
    Without this, the second load in one process (for example a rerun by
    pytest-rerunfailures after an XRootD error) raises
    "Weight with name ... already registered". The library classes are
    registered at conftest import (see above), so they are in every snapshot.
    """
    registries = (WeightWrapper.weight_classes, Calibrator.calibrator_classes)
    saved = [dict(r) for r in registries]
    yield
    for registry, content in zip(registries, saved):
        registry.clear()
        registry.update(content)


# With PC_TEST_FILE_CACHE set, read the input files from a local copy or another XRootD
# server (see tests/file_cache.py)
FILE_CACHE = install_from_environment()


def pytest_sessionfinish(session):
    # In an xdist worker, hand the cache statistics to the controller
    workeroutput = getattr(session.config, "workeroutput", None)
    if FILE_CACHE is not None and workeroutput is not None:
        workeroutput["file_cache_hits"] = sorted(FILE_CACHE.hits)
        workeroutput["file_cache_misses"] = sorted(FILE_CACHE.misses)


@pytest.hookimpl(optionalhook=True)
def pytest_testnodedown(node, error):
    # xdist controller: collect the statistics of each worker
    workeroutput = getattr(node, "workeroutput", {})
    if FILE_CACHE is not None:
        FILE_CACHE.hits.update(workeroutput.get("file_cache_hits", ()))
        FILE_CACHE.misses.update(workeroutput.get("file_cache_misses", ()))


def pytest_terminal_summary(terminalreporter):
    if FILE_CACHE is None:
        return
    misses = sorted(FILE_CACHE.misses - FILE_CACHE.hits)
    terminalreporter.write_sep("-", f"{ENV_VAR}={FILE_CACHE.location}")
    terminalreporter.write_line(
        f"{len(FILE_CACHE.hits)} input files read from there, {len(misses)} from their original URL"
    )
    for url in misses:
        terminalreporter.write_line(f"  not redirected: {url}")
