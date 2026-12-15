"""The skim export writes the branches of the input, not coffea's derived fields,
and does not keep the arrays it read in the events' cache (PERF-013).

coffea's NanoAODSchema adds computed fields to the collections when it reads a
file (the global indices ``Jet_genJetIdxG``, ``GenPart_distinctParentIdxG``, ...).
``uproot_writeable`` used to write them as branches. NanoEvents also caches every
branch it reads for the whole chunk, so after the export every branch stayed in
memory at the size of the input chunk.
"""
import awkward as ak
import numpy as np
import pytest
import uproot
from coffea.nanoevents import NanoAODSchema, NanoEventsFactory

from pocket_coffea.utils import skim
from pocket_coffea.utils.skim import uproot_writeable

NEV = 200


def _write_tree(fout, data):
    # uproot 5 (coffea 2025 port) writes NanoAOD-like trees with mktree
    if hasattr(skim, "write_events_tree"):
        fout.mktree("Events", data)
    else:
        fout["Events"] = data


def _jagged(rng, counts, fn):
    return ak.unflatten(fn(int(np.sum(counts))), counts)


def make_input(path):
    rng = np.random.default_rng(7)
    ngen = rng.integers(3, 8, NEV)
    njet = rng.integers(0, 6, NEV)
    ngenjet = rng.integers(0, 5, NEV)
    nele = rng.integers(0, 3, NEV)
    nmu = rng.integers(0, 3, NEV)

    def local_idx(counts, target_counts):
        # an index into the same event's target collection, or -1
        out = []
        for c, t in zip(counts, target_counts):
            out.append([int(rng.integers(-1, t)) if t > 0 else -1 for _ in range(c)])
        return ak.Array(out)

    # mothers come before their daughters, roots have -1
    mothers = ak.Array([[-1] + [int(rng.integers(-1, i)) for i in range(1, n)] for n in ngen])
    flt = lambda n: rng.normal(30, 10, n).astype(np.float32)

    def p4(counts, charged=False):
        # the kinematic fields every NanoAOD collection has (coffea 2026 requires them)
        f = {k: _jagged(rng, counts, flt) for k in ("pt", "eta", "phi", "mass")}
        if charged:
            f["charge"] = ak.values_astype(_jagged(rng, counts, lambda n: rng.choice([-1, 1], n)), np.int32)
        return f

    data = {
        "run": np.ones(NEV, dtype=np.uint32),
        "luminosityBlock": np.ones(NEV, dtype=np.uint32),
        "event": np.arange(NEV, dtype=np.uint64),
        "genWeight": rng.normal(1, 0.1, NEV).astype(np.float32),
        "PV_npvsGood": rng.integers(0, 40, NEV).astype(np.int32),
        **{f"PV_{c}": rng.normal(0, 1, NEV).astype(np.float32) for c in "xyz"},
        "Jet": ak.zip({
            **p4(njet),
            "genJetIdx": ak.values_astype(local_idx(njet, ngenjet), np.int32),
            "electronIdx1": ak.values_astype(local_idx(njet, nele), np.int32),
            "electronIdx2": ak.values_astype(local_idx(njet, nele), np.int32),
            "muonIdx1": ak.values_astype(local_idx(njet, nmu), np.int32),
            "muonIdx2": ak.values_astype(local_idx(njet, nmu), np.int32),
        }),
        "GenJet": ak.zip(p4(ngenjet)),
        # coffea 2025 adds CorrT1METJet_pt and _mass (alias of rawPt, constant 0)
        "CorrT1METJet": ak.zip({k: _jagged(rng, njet, flt) for k in ("rawPt", "eta", "phi", "area")}),
        "Electron": ak.zip({
            **p4(nele, charged=True),
            "genPartIdx": ak.values_astype(local_idx(nele, ngen), np.int32),
            "jetIdx": ak.values_astype(local_idx(nele, njet), np.int32),
        }),
        "Muon": ak.zip({
            **p4(nmu, charged=True),
            "genPartIdx": ak.values_astype(local_idx(nmu, ngen), np.int32),
            "jetIdx": ak.values_astype(local_idx(nmu, njet), np.int32),
        }),
        "GenPart": ak.zip({
            **p4(ngen),
            "pdgId": ak.values_astype(_jagged(rng, ngen, lambda n: rng.choice([1, 21, 11, -11, 13, 6], n)), np.int32),
            "genPartIdxMother": ak.values_astype(mothers, np.int32),
            "statusFlags": ak.values_astype(_jagged(rng, ngen, lambda n: rng.integers(0, 2**14, n)), np.int32),
        }),
    }
    with uproot.recreate(path) as fout:
        _write_tree(fout, data)
    with uproot.open(path) as f:
        return set(f["Events"].keys())


def read_events(path):
    return NanoEventsFactory.from_root(str(path), treepath="Events", schemaclass=NanoAODSchema).events()


def export(events, path):
    """What BaseProcessorABC.export_skimmed_chunk does with the skimmed events."""
    events["skimRescaleGenWeight"] = np.ones(len(events))
    with uproot.recreate(path) as fout:
        _write_tree(fout, uproot_writeable(events))
    with uproot.open(path) as f:
        return set(f["Events"].keys())


def skimmed(path):
    events = read_events(path)
    mask = ak.to_numpy(events.event % 3 == 0)
    return events[mask]


def test_skim_has_the_input_branches(tmp_path):
    inp = make_input(tmp_path / "in.root")
    branches = export(skimmed(tmp_path / "in.root"), tmp_path / "skim.root")
    assert not [b for b in branches if b.endswith("IdxG")]
    assert branches == inp | {"skimRescaleGenWeight"}


def test_skim_values_and_cross_references(tmp_path):
    make_input(tmp_path / "in.root")
    events = skimmed(tmp_path / "in.root")
    export(events, tmp_path / "skim.root")
    with uproot.open(tmp_path / "in.root") as fin, uproot.open(tmp_path / "skim.root") as fsk:
        mask = fin["Events"]["event"].array(library="np") % 3 == 0
        for b in fin["Events"].keys():
            orig = fin["Events"][b].array()[mask]
            assert ak.to_list(fsk["Events"][b].array()) == ak.to_list(orig), b
    # coffea rebuilds the derived fields from the written branches
    back = read_events(tmp_path / "skim.root")
    events = skimmed(tmp_path / "in.root")
    assert ak.to_list(back.Jet.matched_gen.pt) == ak.to_list(events.Jet.matched_gen.pt)
    assert ak.to_list(back.Electron.matched_jet.pt) == ak.to_list(events.Electron.matched_jet.pt)
    assert ak.to_list(back.GenPart.distinctParent.pdgId) == ak.to_list(events.GenPart.distinctParent.pdgId)
    assert ak.to_list(back.GenPart.parent.pt) == ak.to_list(events.GenPart.parent.pt)


def test_fields_added_by_the_analysis_are_written(tmp_path):
    make_input(tmp_path / "in.root")
    events = skimmed(tmp_path / "in.root")
    events["Jet", "ptx2"] = events.Jet.pt * 2
    branches = export(events, tmp_path / "skim.root")
    assert "Jet_ptx2" in branches


def test_export_releases_the_arrays_it_read(tmp_path):
    make_input(tmp_path / "in.root")
    events = skimmed(tmp_path / "in.root")
    if not hasattr(events, "caches"):
        pytest.skip("no NanoEvents lazy cache (awkward 2)")
    keys = lambda: {k for c in events.caches for k in c.keys()}
    before = keys()
    export(events, tmp_path / "skim.root")
    assert keys() == before
    # the events are still usable afterwards: the branches are read again
    assert ak.to_list(events.Jet.pt) == ak.to_list(skimmed(tmp_path / "in.root").Jet.pt)
