"""`get_xrootd_sites_map` reads the XRootD prefixes of the sites and keeps no file in the
working directory, which the parallel workers of `build-datasets` would share."""
import json

import pytest

from pocket_coffea.utils import rucio


@pytest.fixture
def siteconf(tmp_path, monkeypatch):
    """A SITECONF directory with one site of each kind; the working directory is empty."""
    def xrootd(access="global-ro", **kwargs):
        return {"protocol": "XRootD", "access": access, **kwargs}

    sites = {
        "T2_AA_Prefix": [{"type": "DISK", "rse": "T2_AA_Prefix",
                          "protocols": [{"protocol": "WebDAV", "access": "global-rw", "prefix": "davs://a"},
                                        xrootd(access="site-ro", prefix="root://local-a/"),
                                        xrootd(prefix="root://a/")]}],
        "T1_BB_Rules": [{"type": "TAPE", "rse": "T1_BB_Rules_Tape", "protocols": [xrootd(prefix="root://tape/")]},
                        {"type": "DISK", "rse": "T1_BB_Rules_Disk",
                         "protocols": [xrootd(rules=[{"lfn": "/+store/(.*)", "pfn": "root://b//store/$1"}])]}],
        "T3_CC_NoRse": [{"type": "DISK", "rse": None, "protocols": [xrootd(prefix="root://c/")]}],
    }
    directory = tmp_path / "SITECONF"
    for name, content in sites.items():
        (directory / name).mkdir(parents=True)
        (directory / name / "storage.json").write_text(json.dumps(content))
    (directory / "T2_DD_NoFile").mkdir()
    (directory / "T2_EE_Broken").mkdir()
    (directory / "T2_EE_Broken" / "storage.json").write_text("[{")
    monkeypatch.setattr(rucio, "SITECONF", str(directory) + "/")

    workdir = tmp_path / "work"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    return workdir


EXPECTED = {
    "T2_AA_Prefix": "root://a/",
    "T1_BB_Rules_Disk": {"/+store/(.*)": "root://b//store/$1"},
}


def test_sites_map_content(siteconf):
    assert rucio.get_xrootd_sites_map() == EXPECTED


def test_no_file_in_the_working_directory(siteconf):
    rucio.get_xrootd_sites_map()
    assert list(siteconf.iterdir()) == []


def test_half_written_cache_file_is_not_read(siteconf):
    """What a worker found while another one was writing the cache: it raised JSONDecodeError."""
    (siteconf / ".sites_map.json").write_text('{"T2_AA_Prefix": "root:')
    assert rucio.get_xrootd_sites_map() == EXPECTED
