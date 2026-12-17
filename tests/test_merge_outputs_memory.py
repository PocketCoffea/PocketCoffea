"""merge-outputs adds each batch into the merged result in place.

Adding with ``accumulate([result, batch])`` built a new copy of the whole merged
result for every batch, so the old and the new result were both in memory and
every batch copied all of it again (PERF-016 in the performance review).
"""
import tracemalloc

import hist
import numpy as np
from coffea.util import save

from pocket_coffea.scripts.merge_outputs import merge_group_reduction

NBINS = 60_000  # Weight storage: 16 bytes a bin, about 1 MB a histogram
NFILES = 16


def make_output(i, rng):
    h = hist.Hist(hist.axis.Regular(NBINS, 0, 1, name="x"), storage=hist.storage.Weight())
    h.fill(x=rng.random(1000), weight=rng.random(1000))
    dataset = f"D{i}"
    return {
        "variables": {"h": {"S": {dataset: h}}},
        "cutflow": {"initial": {dataset: 1000}},
        "sum_genweights": {dataset: float(i + 1)},
    }


def write_outputs(tmp_path):
    rng = np.random.default_rng(1)
    outputs = [make_output(i, rng) for i in range(NFILES)]
    files = []
    for i, out in enumerate(outputs):
        f = str(tmp_path / f"output_job_{i}.coffea")
        save(out, f)
        files.append(f)
    return files, outputs


def test_merge_result_unchanged(tmp_path):
    files, outputs = write_outputs(tmp_path)
    merged = merge_group_reduction(files, N_reduction=3, cachedir=str(tmp_path / "cache"), max_mem_gb=1000)
    assert set(merged["variables"]["h"]["S"]) == {f"D{i}" for i in range(NFILES)}
    for i, out in enumerate(outputs):
        d = f"D{i}"
        expected = out["variables"]["h"]["S"][d]
        got = merged["variables"]["h"]["S"][d]
        np.testing.assert_array_equal(got.values(flow=True), expected.values(flow=True))
        np.testing.assert_array_equal(got.variances(flow=True), expected.variances(flow=True))
        assert merged["cutflow"]["initial"][d] == 1000
        assert merged["sum_genweights"][d] == float(i + 1)


def test_merge_same_dataset_summed(tmp_path):
    """Files sharing a dataset are summed, whichever batch they fall in."""
    rng = np.random.default_rng(2)
    outs = [make_output(0, rng) for _ in range(5)]
    files = []
    for i, out in enumerate(outs):
        f = str(tmp_path / f"output_job_{i}.coffea")
        save(out, f)
        files.append(f)
    merged = merge_group_reduction(files, N_reduction=2, cachedir=str(tmp_path / "cache"), max_mem_gb=1000)
    expected = sum(o["variables"]["h"]["S"]["D0"].values(flow=True) for o in outs)
    np.testing.assert_allclose(merged["variables"]["h"]["S"]["D0"].values(flow=True), expected)
    assert merged["cutflow"]["initial"]["D0"] == 5000
    assert merged["sum_genweights"]["D0"] == 5.0


def test_merge_does_not_copy_result(tmp_path):
    # tracemalloc does not see boost-histogram's C++ storage, so the bins here
    # are numpy arrays, which coffea adds with the same add/iadd as histograms.
    files = []
    for i in range(NFILES):
        f = str(tmp_path / f"output_job_{i}.coffea")
        save({"variables": {"h": {"S": {f"D{i}": np.ones(2 * NBINS)}}},
              "cutflow": {"initial": {f"D{i}": 1000}}}, f)
        files.append(f)
    tracemalloc.start()
    try:
        merged = merge_group_reduction(files, N_reduction=2, cachedir=str(tmp_path / "cache"), max_mem_gb=1000)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert len(merged["variables"]["h"]["S"]) == NFILES
    result_bytes = sum(a.nbytes for a in merged["variables"]["h"]["S"].values())
    # In place: the result plus one batch being added (about 1.25 times the
    # result here). Copying the result for each batch holds two results at
    # the last batch (about 2.1 times).
    assert peak < 1.6 * result_bytes, f"peak {peak / 1e6:.1f} MB for a result of {result_bytes / 1e6:.1f} MB"
