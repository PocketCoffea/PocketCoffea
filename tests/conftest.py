import pytest
import uproot
from tests.utils import XROOTD_TIMEOUT

from pocket_coffea.lib.calibrators.calibrator import Calibrator
from pocket_coffea.lib.weights.weights import WeightWrapper

# Default for every uproot.open / NanoEventsFactory.from_root that does not pass its own timeout
uproot.reading.open.defaults["timeout"] = XROOTD_TIMEOUT


@pytest.fixture(autouse=True)
def _restore_class_registries():
    """Restore the global weight and calibrator registries after each test.

    ``load_config`` executes the config file again on every call, so a config
    that defines a ``WeightLambda`` or a ``Calibrator`` registers its name again.
    Without this, the second load in one process (for example a rerun by
    pytest-rerunfailures after an XRootD error) raises
    "Weight with name ... already registered".
    """
    registries = (WeightWrapper.weight_classes, Calibrator.calibrator_classes)
    saved = [dict(r) for r in registries]
    yield
    for registry, content in zip(registries, saved):
        registry.clear()
        registry.update(content)
