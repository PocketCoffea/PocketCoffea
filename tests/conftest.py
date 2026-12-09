import uproot
from tests.utils import XROOTD_TIMEOUT

# Default for every uproot.open / NanoEventsFactory.from_root that does not pass its own timeout
uproot.reading.open.defaults["timeout"] = XROOTD_TIMEOUT
