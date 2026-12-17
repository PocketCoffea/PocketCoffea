import shutil
import subprocess
from pathlib import Path

import pytest
import uproot
from tests.utils import XROOTD_TIMEOUT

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

# Tests that read NanoAOD files over XRootD (EOS and other CMS sites) are marked
# `requires_eos` and skipped without a valid grid proxy. Run the others with
#     pytest tests -m "not requires_eos"
# The marker is added here to every test that uses one of these fixtures, and to the
# full-config tests that run a configuration; mark other such tests explicitly.
EOS_FIXTURES = {"events", "events_run3"}
FULL_CONFIGS_DIR = Path(__file__).parent / "test_full_configs"


def _has_grid_proxy():
    if shutil.which("voms-proxy-info") is None:
        return False
    result = subprocess.run(["voms-proxy-info", "-exists", "-valid", "0:20"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return result.returncode == 0


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "requires_eos: reads files over XRootD; skipped without a valid grid proxy",
    )


def pytest_collection_modifyitems(config, items):
    skip = None
    for item in items:
        fixtures = set(getattr(item, "fixturenames", ()))
        full_config = "base_path" in fixtures and FULL_CONFIGS_DIR in Path(str(item.fspath)).parents
        if fixtures & EOS_FIXTURES or full_config:
            item.add_marker(pytest.mark.requires_eos)
        if item.get_closest_marker("requires_eos") is None:
            continue
        if skip is None:
            skip = (False if _has_grid_proxy() else
                    pytest.mark.skip(reason="needs a valid grid proxy to read files over XRootD"))
        if skip:
            item.add_marker(skip)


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
