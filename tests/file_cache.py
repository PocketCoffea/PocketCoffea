"""Read the tests' input NanoAOD files from a local copy or a chosen XRootD server.

``PC_TEST_FILE_CACHE`` is either

* a local directory holding copies of the input files, laid out by their ``store/...``
  path, e.g. ``$PC_TEST_FILE_CACHE/store/mc/Run3Summer22NanoAODv12/.../66b834d6-....root``.
  Fill it with ``python tests/fetch_test_files.py <dir>``. The copies must be the full
  files: coffea splits a file into chunks from its number of entries, so a trimmed copy
  would change which events a test reads; or
* an XRootD prefix such as ``root://eoscms.cern.ch//eos/cms``: the files are read from
  that server instead of from the host in the URL (often the global redirector). On
  lxplus, CERN EOS holds most of the test inputs.

Every ``uproot.open`` (and so the coffea Runner and ``NanoEventsFactory``) of
``root://<any host>//[eos/cms/]store/...`` is redirected there. A file that is not in
the local directory, or that the XRootD prefix cannot open, is read from its original
URL, and the end of the run lists those files.

Only the pytest process and its xdist workers are redirected: tests that start
``pocket-coffea run`` in a subprocess (``test_runner.py``) are not.
"""
import os
import re
from pathlib import Path

ENV_VAR = "PC_TEST_FILE_CACHE"

# root://host//eos/cms/store/... or root://host//store/... -> store/...
_STORE_PATH = re.compile(r"^root://[^/]+/+(?:eos/cms/+)?(store/.+)$")


def store_path(url):
    """Return the ``store/...`` part of an XRootD URL, or None."""
    match = _STORE_PATH.match(url) if isinstance(url, str) else None
    return match.group(1) if match else None


class FileCache:
    """Redirect XRootD URLs to a local directory or another XRootD prefix."""

    def __init__(self, location):
        location = str(location)
        self.remote = location.startswith("root://")
        self.location = location.rstrip("/") if self.remote else Path(location)
        self.hits = set()
        self.misses = set()

    def target(self, url):
        """Where to read ``url`` from instead, or None to read it from ``url``."""
        path = store_path(url)
        if path is None:
            return None
        if self.remote:
            return f"{self.location}//{path}"
        local = self.location / path
        if local.is_file():
            return str(local)
        self.misses.add(url)
        return None

    def rewrite(self, path):
        """Rewrite the ``path`` argument of ``uproot.open`` (str or dict of files).

        Returns the new argument and the URLs that were redirected.
        """
        if isinstance(path, dict):
            items = [(key, self.target(key)) for key in path]
            new = {(target or key): path[key] for key, target in items}
            return new, [key for key, target in items if target]
        target = self.target(path)
        return (target or path), ([path] if target else [])

    def wrap(self, open_function):
        """Wrap ``uproot.open`` so it reads from the cache."""

        def open_from_cache(path, *args, **kwargs):
            new_path, redirected = self.rewrite(path)
            if not redirected:
                return open_function(path, *args, **kwargs)
            try:
                opened = open_function(new_path, *args, **kwargs)
            except OSError:
                if not self.remote:
                    raise
                # not on that server: read it from the original URL
                self.misses.update(redirected)
                return open_function(path, *args, **kwargs)
            self.hits.update(redirected)
            return opened

        open_from_cache.__wrapped__ = open_function
        return open_from_cache


def install_from_environment():
    """Redirect ``uproot.open`` if ``PC_TEST_FILE_CACHE`` is set; return the cache or None."""
    location = os.environ.get(ENV_VAR)
    if not location:
        return None
    if not location.startswith("root://") and not Path(location).is_dir():
        raise RuntimeError(f"{ENV_VAR}={location} is neither a directory nor a root:// prefix")
    import uproot

    cache = FileCache(location)
    uproot.open = cache.wrap(uproot.open)
    return cache
