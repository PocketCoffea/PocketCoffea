"""get_mu_sf must give each muon the scale factor of its own signed eta.

The MUO maps of the default parameters are either binned in signed eta or binned in
|eta| with a transform node that takes abs(eta) themselves, so the signed eta is the
right input for both. The 2022 and 2022EE HLT maps moved to signed eta in the MUO tag
2026-06-18 while their ID and ISO maps stayed in |eta|.
"""
import gzip
import json

import awkward as ak
import correctionlib
import numpy as np
import pytest
from omegaconf.errors import MissingMandatoryValue

from pocket_coffea.lib.scale_factors import get_mu_sf, sf_mu_leading_trigger
from pocket_coffea.parameters import defaults

ETA = np.array([-2.2, -1.5, -1.0, -0.4, 0.4, 1.0, 1.5, 2.2])
PT = np.full(len(ETA), 30.0)


@pytest.fixture(scope="module")
def params():
    try:
        return defaults.get_default_parameters()
    except FileNotFoundError as err:
        pytest.skip(f"default parameters need /cvmfs: {err}")


def _muon_years(params):
    years = []
    for year in params.lepton_scale_factors.muon_sf.JSONfiles:
        try:
            params.lepton_scale_factors.muon_sf.JSONfiles[year].file
        except MissingMandatoryValue:
            continue  # no MUO file for this year yet
        years.append(year)
    return years


def _load_json(path):
    with (gzip.open(path) if path.endswith(".gz") else open(path)) as f:
        return json.load(f)


def _first_eta_node(node):
    """The first binning/transform node acting on the eta input, depth first."""
    if isinstance(node, dict):
        if node.get("input") == "eta" and node.get("nodetype") in ("binning", "transform"):
            return node
        for value in node.values():
            found = _first_eta_node(value)
            if found is not None:
                return found
    elif isinstance(node, list):
        for value in node:
            found = _first_eta_node(value)
            if found is not None:
                return found
    return None


@pytest.mark.parametrize("year", ["2022_preEE", "2022_postEE"])
def test_2022_trigger_sf_uses_signed_eta(params, year):
    mu = params.lepton_scale_factors.muon_sf
    sf = ak.to_numpy(get_mu_sf(params, year, ak.Array(PT), ak.Array(ETA), [len(ETA)], key="trigger")[0][0])
    ref = correctionlib.CorrectionSet.from_file(mu.JSONfiles[year].file)[mu.sf_name[year].trigger]
    np.testing.assert_allclose(sf, ref.evaluate(ETA, PT, "nominal"))
    # The map is not symmetric in eta, so |eta| would give other values
    assert not np.allclose(sf[:4], sf[4:][::-1])


@pytest.mark.parametrize("year", ["2022_preEE", "2022_postEE"])
def test_2022_leading_muon_trigger_sf_uses_signed_eta(params, year):
    mu = params.lepton_scale_factors.muon_sf
    # The leading muon of each event is at ETA, behind a softer muon at the opposite eta
    muons = ak.zip({
        "pt": ak.Array([[10.0, 30.0]] * len(ETA)),
        "eta": ak.Array([[-eta, eta] for eta in ETA]),
    })
    events = ak.zip({mu.collection: muons}, depth_limit=1)
    sf, sfup, sfdown = sf_mu_leading_trigger(params, year=year, events=events)
    ref = correctionlib.CorrectionSet.from_file(mu.JSONfiles[year].file)[mu.sf_name[year].trigger]
    for got, variation in zip((sf, sfup, sfdown), ("nominal", "systup", "systdown")):
        np.testing.assert_allclose(ak.to_numpy(got), ref.evaluate(ETA, PT, variation), err_msg=variation)


def test_every_muon_sf_matches_the_file_at_signed_eta(params):
    mu = params.lepton_scale_factors.muon_sf
    for year in _muon_years(params):
        cset = correctionlib.CorrectionSet.from_file(mu.JSONfiles[year].file)
        for key in ("id", "iso", "trigger"):
            out = get_mu_sf(params, year, ak.Array(PT), ak.Array(ETA), [len(ETA)], key=key)
            ref = cset[mu.sf_name[year][key]]
            for got, variation in zip(out, ("nominal", "systup", "systdown")):
                np.testing.assert_allclose(
                    ak.to_numpy(got[0]), ref.evaluate(ETA, PT, variation),
                    err_msg=f"{year} {key} {variation}",
                )


def test_every_muon_sf_accepts_signed_eta(params):
    """Guard for the assumption of get_mu_sf: a map is either binned in signed eta or
    takes abs(eta) itself. A map binned from 0 without that transform would need |eta|."""
    mu = params.lepton_scale_factors.muon_sf
    for year in _muon_years(params):
        corrections = {c["name"]: c for c in _load_json(mu.JSONfiles[year].file)["corrections"]}
        for key in ("id", "iso", "trigger"):
            node = _first_eta_node(corrections[mu.sf_name[year][key]]["data"])
            assert node is not None, f"{year} {key}: no eta node"
            if node["nodetype"] == "transform":
                assert node["rule"].get("expression") == "abs(x)", f"{year} {key}: {node['rule']}"
            else:
                assert node["edges"][0] < 0, f"{year} {key}: binned from {node['edges'][0]} without abs()"
