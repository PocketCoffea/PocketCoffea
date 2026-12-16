"""PC_TEST_FILE_CACHE: input files are read from local copies instead of over XRootD."""
import awkward as ak
import coffea
import numpy as np
import pytest
import uproot
from coffea import processor
from coffea.nanoevents import BaseSchema, NanoEventsFactory

from tests import file_cache
from tests.fetch_test_files import collect_urls

STORE = "store/mc/Campaign/Sample/NANOAODSIM/v1/0000/file.root"
# A host that cannot resolve: the test fails if anything tries to reach it
URL = f"root://nowhere.invalid//{STORE}"
NEVENTS = 25


@pytest.fixture
def cache(tmp_path, monkeypatch):
    local = tmp_path / STORE
    local.parent.mkdir(parents=True)
    with uproot.recreate(local) as f:
        f.mktree("Events", {"event": np.int64, "x": np.float64})
        f["Events"].extend({"event": np.arange(NEVENTS, dtype=np.int64),
                            "x": np.arange(NEVENTS, dtype=np.float64) * 0.5})
    monkeypatch.setenv(file_cache.ENV_VAR, str(tmp_path))
    monkeypatch.setattr(uproot, "open", uproot.open)  # restored after the test
    installed = file_cache.install_from_environment()
    assert installed is not None
    return installed


@pytest.mark.parametrize("url, expected", [
    (f"root://xrootd-cms.infn.it//{STORE}", STORE),
    (f"root://eoscms.cern.ch//eos/cms/{STORE}", STORE),
    (f"root://eoscms.cern.ch///eos/cms//{STORE}", STORE),
    ("root://eosuser.cern.ch//eos/user/n/name/file.root", None),
    (f"/{STORE}", None),
])
def test_store_path(url, expected):
    assert file_cache.store_path(url) == expected


def test_nanoevents_read_from_cache(cache):
    # coffea 0.7 takes the URL and reads "Events"; later versions need the tree named with the file
    source = URL if coffea.__version__.startswith("0.7.") else {URL: "Events"}
    events = NanoEventsFactory.from_root(source, schemaclass=BaseSchema).events()
    assert ak.to_list(events.event) == list(range(NEVENTS))
    assert cache.hits == {URL} and not cache.misses


class SumX(processor.ProcessorABC):
    def process(self, events):
        return {"n": len(events), "sumx": float(ak.sum(events.x))}

    def postprocess(self, accumulator):
        return accumulator


def test_runner_reads_from_cache(cache):
    # The Runner opens the file twice: for the number of entries and for each chunk
    run = processor.Runner(executor=processor.IterativeExecutor(), schema=BaseSchema,
                           chunksize=10)
    output = run({"dataset": [URL]}, treename="Events", processor_instance=SumX())
    assert output == {"n": NEVENTS, "sumx": 0.5 * sum(range(NEVENTS))}
    assert cache.hits == {URL}


def test_missing_file_is_left_unchanged(cache):
    other = "root://eoscms.cern.ch//eos/cms/store/user/someone/not_cached.root"
    assert cache.rewrite(other) == (other, [])
    assert cache.rewrite({other: "Events", URL: "Events"}) == (
        {other: "Events", str(cache.location / STORE): "Events"}, [URL])
    assert other in cache.misses


def _fake_open(available):
    """A stand-in for uproot.open that only knows the paths in ``available``."""
    calls = []

    def fake_open(path, **kwargs):
        calls.append(path)
        files = list(path) if isinstance(path, dict) else [path]
        if not set(files) <= available:
            raise FileNotFoundError(path)
        return path

    return fake_open, calls


PREFIX = "root://eoscms.cern.ch//eos/cms"
AT_PREFIX = f"{PREFIX}//{STORE}"


@pytest.mark.parametrize("url", [
    f"root://xrootd-cms.infn.it//{STORE}",
    f"root://xrootd-cms.infn.it///{STORE}",
    f"root://eoscms.cern.ch//eos/cms/{STORE}",
])
def test_prefix_redirects_to_server(url):
    cache = file_cache.FileCache(PREFIX + "/")
    fake_open, calls = _fake_open({AT_PREFIX})
    assert cache.wrap(fake_open)(url, timeout=5) == AT_PREFIX
    assert calls == [AT_PREFIX]
    assert cache.hits == {url} and not cache.misses


def test_prefix_falls_back_to_original_url():
    cache = file_cache.FileCache(PREFIX)
    original = f"root://xrootd-cms.infn.it//{STORE}"
    fake_open, calls = _fake_open({original})
    assert cache.wrap(fake_open)({original: None}) == {original: None}
    assert calls == [{AT_PREFIX: None}, {original: None}]
    assert cache.misses == {original} and not cache.hits


def test_prefix_leaves_other_urls_alone():
    cache = file_cache.FileCache(PREFIX)
    fake_open, calls = _fake_open({"/local/file.root"})
    assert cache.wrap(fake_open)("/local/file.root") == "/local/file.root"
    assert calls == ["/local/file.root"] and not cache.hits and not cache.misses


def test_prefix_from_environment(monkeypatch):
    monkeypatch.setenv(file_cache.ENV_VAR, PREFIX)
    monkeypatch.setattr(uproot, "open", uproot.open)  # restored after the test
    installed = file_cache.install_from_environment()
    assert installed.remote and installed.location == PREFIX
    assert uproot.open.__wrapped__ is not None


def test_not_installed_without_variable(monkeypatch):
    monkeypatch.delenv(file_cache.ENV_VAR, raising=False)
    open_function = uproot.open
    assert file_cache.install_from_environment() is None
    assert uproot.open is open_function


def test_variable_must_name_a_directory(tmp_path, monkeypatch):
    monkeypatch.setenv(file_cache.ENV_VAR, str(tmp_path / "missing"))
    with pytest.raises(RuntimeError, match="neither a directory nor a root:// prefix"):
        file_cache.install_from_environment()


def test_fetch_collects_the_test_inputs():
    urls = collect_urls()
    assert urls, "no input file found under tests/"
    for store, store_urls in urls.items():
        assert "/NANOAOD" in store and store.endswith(".root")
        assert all(file_cache.store_path(url) == store for url in store_urls)
    # the `events` fixture's file
    assert any("TTTo2L2Nu_TuneCP5_13TeV-powheg-pythia8" in store for store in urls)
    # not the inputs recorded in old reference outputs, nor commented-out ones
    assert not any("C1FD87EB-3052-524A-8DAD-1C95A6EABBF0" in store for store in urls)
    assert not any("00525c9a-c32a-4bed-8290-5a8cfb3c2536" in store for store in urls)
