import awkward as ak
import numpy as np
import pytest

from pocket_coffea.lib.categorization import MaskStorage


def test_mask_storage_1D():
    jet_pt = ak.Array([[50.0, 40.0, 30.0, 20.0], [60.0], [], [45.0, 35.0, 5.0, 25.0, 15.0]])
    has_4jets = ak.num(jet_pt[jet_pt > 10]) > 3       # T F F T
    has_jet = ak.num(jet_pt) > 0                      # T T F T
    leading_60 = ak.fill_none(ak.max(jet_pt, axis=1) >= 60, False)  # F T F F

    storage = MaskStorage(dim=1)
    storage.add("4jets", has_4jets)
    storage.add("jet", has_jet)
    storage.add("leading_60", leading_60)
    assert storage.names == ["4jets", "jet", "leading_60"]

    # one cut, and the AND of several
    assert np.array_equal(storage.all(["4jets"]), [True, False, False, True])
    assert np.array_equal(storage.all(["4jets", "jet"]), [True, False, False, True])
    assert np.array_equal(storage.all(["jet", "leading_60"]), [False, True, False, False])
    assert np.array_equal(storage.all(["4jets", "leading_60"]), [False] * 4)

    # a mask on the jets is refused and not stored
    with pytest.raises(Exception, match="dim>1 mask to a dim=1 storage"):
        storage.add("jetpt", jet_pt > 10)
    assert storage.names == ["4jets", "jet", "leading_60"]
