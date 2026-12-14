import functools
import gzip
import cloudpickle
import awkward as ak
import numpy as np
import correctionlib
from omegaconf import OmegaConf
from pocket_coffea.lib.correction_cache import load_correction_set
from coffea.jetmet_tools import  CorrectedMETFactory
from correctionlib.schemav2 import Correction, CorrectionSet
from ..utils.utils import get_nano_version, replace_at_indices


def get_rho(events, nano_version):
    if nano_version >= 12:
        return events.Rho.fixedGridRhoFastjetAll
    else:
        return events.fixedGridRhoFastjetAll


def add_jec_variables(jets, event_rho, isMC=True, gen_match_dr=None, nomatch_value=0.0):
    """Add the inputs of the JEC/JER evaluation (pt_raw, mass_raw, event_rho, pt_gen).

    pt_gen is the pt of the matched gen jet, or ``nomatch_value`` when there is no match.
    The legacy coffea factory expects 0 for "no match"; the correctionlib JERSmear node
    expects -1 (0 falls in its scaling bin [0, 1) and gives factor = JERsf).
    ``gen_match_dr``: when set, the NanoAOD gen match is also required to satisfy
    dR < gen_match_dr (JME recommendation: R/2), otherwise the jet counts as unmatched.
    """
    # Check if pt is defined, if not take the rawPt
    if "pt" not in jets.fields:
        jets["pt"] = jets.rawPt
        jets["pt_raw"] = jets.rawPt
        if "rawMass" in jets.fields:    
            jets["mass_raw"] = jets.rawMass
        else:
            # NanoAODv12 does not have rawMass for corrT1METjet
            jets["mass_raw"] = ak.zeros_like(jets.rawPt)
    else:
        jets["pt_raw"] = (1 - jets.rawFactor) * jets.pt
        jets["mass_raw"] = (1 - jets.rawFactor) * jets.mass
    jets["event_rho"] = ak.broadcast_arrays(event_rho, jets.pt)[0]
    if isMC:
        try:
            gen = jets.matched_gen
            pt_gen = ak.fill_none(gen.pt, nomatch_value)
            if gen_match_dr is not None:
                dr = ak.fill_none(jets.delta_r(gen), np.inf)
                pt_gen = ak.where(dr < gen_match_dr, pt_gen, nomatch_value)
        except AttributeError:
            # collection without gen match (e.g. CorrT1METJet)
            pt_gen = ak.full_like(jets.pt, nomatch_value)
        jets["pt_gen"] = ak.values_astype(pt_gen, np.float32)
    return jets

def add_jec_variables_subjet(jets, event_rho, isMC=True):
    jets["pt_raw"] = (1 - jets.rawFactor) * jets.pt
    jets["mass_raw"] = (1 - jets.rawFactor) * jets.mass
    jets["event_rho"] = ak.broadcast_arrays(event_rho, jets.pt)[0]

    return jets


def load_jet_factory(params):
    #read the factory file from params and load it
    with gzip.open(params.jets_calibration.factory_file) as fin:
        try:
            return cloudpickle.load(fin)
        except Exception as e:
            print(f"Error loading the jet factory file: {params.jets_calibration.factory_file} --> Please remove the file and rerun the code")
            raise Exception(f"Error loading the jet factory file: {params.jets_calibration.factory_file} --> Please remove the file and rerun the code")
        
        
def met_correction_after_jec(events, METcoll, jets_pre_jec, jets_post_jec):
    '''This function rescale the MET vector by minus delta of the jets after JEC correction
    and before the jEC correction.
    This can be used also to rescale the MET when updating on the fly the JEC calibration. '''
    orig_tot_px = ak.sum(jets_pre_jec.px, axis=1)
    orig_tot_py = ak.sum(jets_pre_jec.py, axis=1)
    new_tot_px = ak.sum(jets_post_jec.px, axis=1)
    new_tot_py = ak.sum(jets_post_jec.py, axis=1)
    newpx =  events[METcoll].px - (new_tot_px - orig_tot_px) 
    newpy =  events[METcoll].py - (new_tot_py - orig_tot_py) 
    
    newMetPhi = np.arctan2(newpy, newpx)
    newMetPt = (newpx**2 + newpy**2)**0.5
    return  {"pt": newMetPt, "phi": newMetPhi}


def met_correction(params, MET, jets):
    met_factory = CorrectedMETFactory(params.jet_calibration.jec_name_map) # to be fixed
    return met_factory.build(MET, jets, {})
    
def met_xy_correction(params, events, METcol,  year, era):
    '''Apply MET xy corrections to MET collection'''
    metx = events[METcol].pt * np.cos(events[METcol].phi)
    mety = events[METcol].pt * np.sin(events[METcol].phi)
    nPV = events.PV.npvs

    if era == "MC":
        params_ = params["MET_xy"]["MC"][year]
    else:
        params_ = params["MET_xy"]["Data"][year][era]

    metx = metx - (params_[0][0] * nPV + params_[0][1])
    mety = mety - (params_[1][0] * nPV + params_[1][1])
    pt_corr = np.hypot(metx, mety)
    phi_corr = np.arctan2(mety, metx)
    
    return pt_corr, phi_corr


def jet_selection(events, jet_type, params, year, leptons_collection="", jet_tagger=""):
    """Select the jets of the ``jet_type`` collection passing ``params.object_preselection[jet_type]``.

    The jet selection mitigations of ``params.jets_calibration.jets_mitigation`` are
    applied to the AK4 jets (not to the ``FatJet`` collection) if switched on there (all off
    by default), each one separately:
    ``pt_cut_HE`` / ``pt_cut_HF`` reject the low-pt forward jets (year-dependent pt threshold
    and |eta| regions), ``raw_factor_cut`` rejects the jets with an anomalous JEC
    (rawFactor > ``max_raw_factor``).

    With ``jet_veto_map`` in the object preselection of an AK4 collection, the jets inside
    the vetoed regions of the jet veto map are rejected (per-jet veto, see
    :func:`jet_veto_map_mask`) instead of vetoing the whole event: ``jet_veto_map: True``
    uses the default JME jet selection, a mapping overrides the arguments of
    :func:`jet_veto_map_mask` (``pt_field``, ``min_pt``, ``max_abs_eta``,
    ``max_em_fraction``).
    """
    jets = events[jet_type]
    cuts = params.object_preselection[jet_type]

    # For nanoV15 no jetId key in Nano anymore. 
    # For nanoV12 (i.e. 22/23), jet Id is also buggy, should therefore be rederived
    # in the following, if nano_version not explicitly specified in params, v9 is assumed for Run2UL, v12 for 22/23 and v15 for 2024
    jets["jetId_corrected"] = compute_jetId(events, jet_type, params, year)
    nano_version = get_nano_version(events, params, year)
    # Mask for  jets not passing the preselection
    mask_presel = (
        (jets.pt > cuts["pt"])
        & (np.abs(jets.eta) < cuts["eta"])
        & (jets.jetId_corrected >= cuts["jetId"])
    )
    if jet_type != "FatJet":
        # the jets mitigations are for the AK4 jets only
        mask_presel = mask_presel & jet_mitigations_mask(
            jets, OmegaConf.select(params, "jets_calibration.jets_mitigation"), year
        )
    veto_cfg = cuts.get("jet_veto_map", None)
    if veto_cfg:
        if jet_type == "FatJet":
            raise NotImplementedError("The per-jet jet veto map is implemented for the AK4 jets only.")
        veto_kwargs = {} if veto_cfg is True else dict(veto_cfg)
        mask_presel = mask_presel & jet_veto_map_mask(
            events, year, params, jet_collection=jet_type, **veto_kwargs
        )
    # Lepton cleaning
    # Only jets that are more distant than dr to ALL leptons are tagged as good jets
    if leptons_collection != "":
        dR_jets_lep = jets.metric_table(events[leptons_collection])
        mask_lepton_cleaning = ak.prod(dR_jets_lep > cuts["dr_lepton"], axis=2) == 1
    else:
        mask_lepton_cleaning = True

    if jet_type == "Jet":
        # Selection on PUid. Only available in Run2 UL, thus we need to determine which sample we run over;
        if year in ['2016_PreVFP', '2016_PostVFP','2017','2018'] and nano_version <= 9:
            mask_jetpuid = (jets.puId >= params.jet_scale_factors.jet_puId[year]["working_point"][cuts["puId"]["wp"]]) | (
                jets.pt >= cuts["puId"]["maxpt"]
            )
        else:
            mask_jetpuid = True
  
        mask_good_jets = mask_presel & mask_lepton_cleaning & mask_jetpuid

        if jet_tagger != "":
            if "PNet" in jet_tagger:
                B   = "btagPNetB"
                CvL = "btagPNetCvL"
                CvB = "btagPNetCvB"
            elif "DeepFlav" in jet_tagger:
                B   = "btagDeepFlavB"
                CvL = "btagDeepFlavCvL"
                CvB = "btagDeepFlavCvB"
            elif "RobustParT" in jet_tagger:
                B   = "btagRobustParTAK4B"
                CvL = "btagRobustParTAK4CvL"
                CvB = "btagRobustParTAK4CvB"
            elif "UParT" in jet_tagger:
                B   = "btagUParTAK4B"
                CvL = "btagUParTAK4CvL"
                CvB = "btagUParTAK4CvB"
            else:
                raise NotImplementedError(f"This tagger is not implemented: {jet_tagger}")
            
            if B not in jets.fields or CvL not in jets.fields or CvB not in jets.fields:
                raise NotImplementedError(f"{B}, {CvL}, and/or {CvB} are not available in the input.")

            jets["btagB"] = jets[B]
            jets["btagCvL"] = jets[CvL]
            jets["btagCvB"] = jets[CvB]

    elif jet_type == "FatJet":
        # Apply the msd and preselection cuts
        mask_msd = events.FatJet.msoftdrop > cuts["msd"]
        mask_good_jets = mask_presel & mask_msd & mask_lepton_cleaning

        if jet_tagger != "":
            if "PNetMD" in jet_tagger:
                BB   = "particleNet_XbbVsQCD"
                CC   = "particleNet_XccVsQCD"
            elif "PNet" in jet_tagger:
                BB   = "particleNetWithMass_HbbvsQCD"
                CC   = "particleNetWithMass_HccvsQCD"
            else:
                raise NotImplementedError(f"This tagger is not implemented: {jet_tagger}")
            
            if BB not in jets.fields or CC not in jets.fields:
                raise NotImplementedError(f"{BB} and/or {CC} are not available in the input.")

            jets["btagBB"] = jets[BB]
            jets["btagCC"] = jets[CC]

    return jets[mask_good_jets], mask_good_jets

def jet_veto_map_mask(
    events,
    year,
    params,
    jet_collection="Jet",
    pt_field="pt",
    min_pt=15.0,
    max_abs_eta=5.19,
    max_em_fraction=0.9,
):
    """Per-jet jet veto map mask: False for the jets that would veto the event.

    A jet vetoes the event (https://cms-jme-jerc.docs.cern.ch/recommendations/jet-veto-maps/)
    if it passes the minimal JME selection (tightLepVeto ID, ``pt_field`` pt > ``min_pt``,
    |eta| < ``max_abs_eta``, EM fraction neEmEF + chEmEF < ``max_em_fraction``) and lies
    in a vetoed region of the map ``params.jet_scale_factors.vetomaps[year]``. All the other
    jets (also the ones not passing the minimal selection) are True.

    The event veto (:func:`pocket_coffea.lib.cut_functions.get_JetVetoMap_Mask`) is
    ``ak.all(jet_veto_map_mask(...), axis=1)``; with the per-jet mask the analysis can
    instead drop only the vetoed jets (e.g. ``jet_veto_map`` in the object preselection
    of :func:`jet_selection`) and store both flags.

    The jet ID is computed as for the AK4PFPuppi jets (``Jet`` jet type) on the
    ``jet_collection`` jets, so that a calibrated copy of the jets can be used.
    """
    jets = events[jet_collection]
    jet_id = compute_jetId(events, "Jet", params, year, jet_collection=jet_collection)
    considered = (
        (jet_id >= 6)  # tightLepVeto
        & (np.abs(jets.eta) < max_abs_eta)
        & (jets[pt_field] > min_pt)
        & ((jets.neEmEF + jets.chEmEF) < max_em_fraction)
    )
    vetomap = params.jet_scale_factors.vetomaps[year]
    corr = load_correction_set(vetomap["file"])[vetomap["name"]]
    flat = ak.flatten(jets)
    # eta and phi inside the map binning (no overflow bins); the jets outside the
    # |eta| range of the map are not considered anyway
    eta = np.clip(ak.to_numpy(flat.eta), -5.19, 5.19)
    phi = np.clip(ak.to_numpy(flat.phi), -3.14159, 3.14159)
    in_vetoed_region = ak.unflatten(
        corr.evaluate("jetvetomap", eta, phi) > 0, ak.num(jets)
    )
    return ~(considered & in_vetoed_region)


def compute_jetId(events, jet_type, params, year, jet_collection=None):
    """
    Add (or recompute) jet ID to the jets object based on the NanoAOD version.
    Inspired by https://gitlab.cern.ch/cms-analysis/general/HiggsDNA/-/blob/master/higgs_dna/tools/jetID.py
    """
    jets = events[jet_collection or jet_type]
    # Get the nano version from events metadata or from default parameters
    nano_version = get_nano_version(events, params, year)
    abs_eta = abs(jets.eta)
    # Return the existing jetId for NanoAOD versions below 12
    if nano_version < 12:
        return jets.jetId

    # For NanoAOD version 12 and above, we recompute the jet ID criteria
    # https://twiki.cern.ch/twiki/bin/viewauth/CMS/JetID13p6TeV
    elif nano_version == 12:
        if jet_type == "Jet":
            # Default tight
            passJetIdTight = ak.where(
                abs_eta <= 2.7,
                (jets.jetId & (1 << 1)) > 0,  # Tight criteria for abs_eta <= 2.7
                ak.where(
                    (abs_eta > 2.7) & (abs_eta <= 3.0),
                    ((jets.jetId & (1 << 1)) > 0) & (jets.neHEF < 0.99),  # Tight criteria for 2.7 < abs_eta <= 3.0
                    ((jets.jetId & (1 << 1)) > 0) & (jets.neEmEF < 0.4)  # Tight criteria for 3.0 < abs_eta
                )
            )
            # Default tight lepton veto
            passJetIdTightLepVeto = ak.where(
                abs_eta <= 2.7,
                passJetIdTight & (jets.muEF < 0.8) & (jets.chEmEF < 0.8),  # add lepton veto for abs_eta <= 2.7
                passJetIdTight  # No lepton veto for 2.7 < abs_eta
            )
            return (passJetIdTight * (1 << 1)) | (passJetIdTightLepVeto * (1 << 2))

        elif jet_type == "FatJet":
            # For nanoAOD v12, only using the original branch in the tracker acceptance
            passJetIdTight = ak.where(
                abs_eta <= 2.7,
                (jets.jetId & (1 << 1)) > 0,  # Tight criteria for abs_eta <= 2.7
                ak.zeros_like(jets.jetId) 
                )
            # Not tight lepveto for FatJet
            return (passJetIdTight * (1 << 1)) 
        else:
            raise ValueError(f"Jet type {jet_type} not recognized for JetID")

    # nanoAOD = v15 and Run2 (2016)
    elif year == '2016_PreVFP_v15' or year == '2016_PostVFP_v15':

         ### Following this code: https://twiki.cern.ch/twiki/bin/viewauth/CMS/JetID13TeVUL?extralog=-%20caching%20topic#NanoAODv15

         counts = ak.num(jets)
         jets = ak.flatten(jets, axis=1)

         eval_dict = {
             "eta": jets.eta,
             "chHEF": jets.chHEF,
             "neHEF": jets.neHEF,
             "chEmEF": jets.chEmEF,
             "neEmEF": jets.neEmEF,
             "muEF": jets.muEF,
             "chMultiplicity": jets.chMultiplicity,
             "neMultiplicity": jets.neMultiplicity,
             "multiplicity": jets.chMultiplicity + jets.neMultiplicity
         }

         idTight_region_1 = (
                            (abs(jets.eta) <= 2.4)
                            & (jets.neHEF < 0.9)
                            & (jets.neEmEF < 0.9)
                            & (jets.chMultiplicity+jets.neMultiplicity > 1)
                            & (jets.chHEF > 0.0)
                            & (jets.chMultiplicity > 0)
                            )

         idTight_region_2 = (
                            ((abs(jets.eta) > 2.4) & (abs(jets.eta) <= 2.7))
                            & (jets.neHEF < 0.98)
                            & (jets.neEmEF < 0.99)
                            )

         idTight_region_3 = (
                            ((abs(jets.eta) > 2.7) & (abs(jets.eta) <= 3.0))
                            & (jets.neMultiplicity >= 1)
                            )

         idTight_region_4 = (
                            (abs(jets.eta) > 3.0)
                            & (jets.neMultiplicity > 2)
                            & (jets.neEmEF < 0.9)
                            )

         idTight = idTight_region_1 | idTight_region_2 | idTight_region_3 | idTight_region_4

         idTightLepVeto_region_1 = (
                                    (abs(jets.eta) <= 2.4)
                                    & (idTight)
                                    & (jets.muEF < 0.8)
                                    & (jets.chEmEF < 0.8)
                                    )
        
         idTightLepVeto_region_2 = (
                                    (abs(jets.eta) > 2.4)
                                    & (idTight)
                                    )

         idTightLepVeto = idTightLepVeto_region_1 | idTightLepVeto_region_2

         idTight_value = idTight * 2          # bit2
         idTightLepVeto_value = idTightLepVeto * 4   # bit3

         id_value = idTight_value + idTightLepVeto_value

         return ak.unflatten(id_value, counts)



    # nanoAOD = v15 and Run2 (2017 - 2018)
    elif year == '2017_v15' or year == '2018_v15':

         ### Following this code: https://twiki.cern.ch/twiki/bin/viewauth/CMS/JetID13TeVUL?extralog=-%20caching%20topic#NanoAODv15

         counts = ak.num(jets)
         jets = ak.flatten(jets, axis=1)

         eval_dict = {
             "eta": jets.eta,
             "chHEF": jets.chHEF,
             "neHEF": jets.neHEF,
             "chEmEF": jets.chEmEF,
             "neEmEF": jets.neEmEF,
             "muEF": jets.muEF,
             "chMultiplicity": jets.chMultiplicity,
             "neMultiplicity": jets.neMultiplicity,
             "multiplicity": jets.chMultiplicity + jets.neMultiplicity
         }
        
        
         idTight_region_1 = (
                            (abs(jets.eta) <= 2.6)
                            & (jets.neHEF < 0.9)
                            & (jets.neEmEF < 0.9)
                            & (jets.chMultiplicity+jets.neMultiplicity > 1)
                            & (jets.chHEF > 0.0)
                            & (jets.chMultiplicity > 0)
                            )

         idTight_region_2 = (
                            ((abs(jets.eta) > 2.6) & (abs(jets.eta) <= 2.7))
                            & (jets.neHEF < 0.90)
                            & (jets.neEmEF < 0.99)
                            )

         idTight_region_3 = (
                            ((abs(jets.eta) > 2.7) & (abs(jets.eta) <= 3.0))
                            & (jets.neHEF < 0.9999)
                            )

         idTight_region_4 = (
                            (abs(jets.eta) > 3.0)
                            & (jets.neMultiplicity > 2)
                            & (jets.neEmEF < 0.9)
                            )

         idTight = idTight_region_1 | idTight_region_2 | idTight_region_3 | idTight_region_4

         idTightLepVeto_region_1 = (
                                    (abs(jets.eta) <= 2.7)
                                    & (idTight)
                                    & (jets.muEF < 0.8)
                                    & (jets.chEmEF < 0.8)
                                    )
        
         idTightLepVeto_region_2 = (
                                    (abs(jets.eta) > 2.7)
                                    & (idTight)
                                    )

         idTightLepVeto = idTightLepVeto_region_1 | idTightLepVeto_region_2

         idTight_value = idTight * 2          # bit2
         idTightLepVeto_value = idTightLepVeto * 4   # bit3

         id_value = idTight_value + idTightLepVeto_value

         return ak.unflatten(id_value, counts)


    elif nano_version >= 15:
        # Example code: https://gitlab.cern.ch/cms-nanoAOD/jsonpog-integration/-/blob/master/examples/jetidExample.py?ref_type=heads
        # Load CorrectionSet
        jsonFile = params.jet_scale_factors.jet_id[year]
        cset = load_correction_set(jsonFile)

        counts = ak.num(jets)
        jets = ak.flatten(jets, axis=1)

        eval_dict = {
            "eta": jets.eta,
            "chHEF": jets.chHEF,
            "neHEF": jets.neHEF,
            "chEmEF": jets.chEmEF,
            "neEmEF": jets.neEmEF,
            "muEF": jets.muEF,
            "chMultiplicity": jets.chMultiplicity,
            "neMultiplicity": jets.neMultiplicity,
            "multiplicity": jets.chMultiplicity + jets.neMultiplicity
        }

            
        ## Default tight for NanoAOD version 13 and above
        jet_algo_mapping = params.jets_calibration.collection[year]
        jet_algo = next((k for k, v in jet_algo_mapping.items() if v == jet_type), None)
        if jet_algo==None:
            raise Exception(f"No mapping jet_type ({jet_type}) -> jet_algo (e.g. AK4PFPuppi) defined for year {year}")
        if "AK4PFPuppi" in jet_algo: jet_algo = "AK4PFPuppi"
        jet_algo = jet_algo.replace("PF", "").upper()

        if jet_algo+"_Tight" not in list(cset.keys()):
            raise Exception(f"No correction for jet collection {jet_algo} defined in correctionlib file {jsonFile}")
        idTight = cset[jet_algo+"_Tight"]
        inputsTight = [eval_dict[input.name] for input in idTight.inputs]
        idTight_value = idTight.evaluate(*inputsTight) * 2  # equivalent to bit2

        # Default tight lepton veto
        idTightLepVeto = cset[jet_algo+"_TightLeptonVeto"]
        inputsTightLepVeto = [eval_dict[input.name] for input in idTightLepVeto.inputs]
        idTightLepVeto_value = idTightLepVeto.evaluate(*inputsTightLepVeto) * 4  # equivalent to bit3

        # Default jet ID
        id_value = idTight_value + idTightLepVeto_value

        return ak.unflatten(id_value, counts)


def get_btag_wp_threshold(btag, wp, tagger=None):
    """Return the numeric threshold of a working point, resolving the tagger.

    ``btag`` is the per-year b-tagging block ``btagging.working_point.<year>``.
    Both the flat (``btagging_WP: {L: ...}``) and the nested-by-tagger
    (``btagging_WP: {<tagger>: {L: ...}}``) layouts are supported.

    Args:
        btag: the per-year b-tagging parameters block.
        wp: working-point name (e.g. ``"L"``, ``"M"``, ``"T"``).
        tagger: b-tag discriminant branch. When ``None`` it is taken from
            ``btag["btagging_algorithm"]``.

    Returns:
        float: the discriminant threshold for the working point.
    """
    if tagger is None:
        tagger = btag["btagging_algorithm"]
    wps = btag["btagging_WP"]
    return wps[tagger][wp] if tagger in wps else wps[wp]


def btagging(Jet, btag, wp, veto=False):
    tagger = btag["btagging_algorithm"]
    threshold = get_btag_wp_threshold(btag, wp, tagger)
    if veto:
        return Jet[Jet[tagger] < threshold]
    else:
        return Jet[Jet[tagger] > threshold]


def get_btag_wp_score(params, year, wp, tagger):
    """Read a b-tag working-point discriminant cut from the BTV correctionlib JSON.

    The score is taken directly from the same ``btagging.json.gz`` that provides
    the shape SF (``jet_scale_factors.btagSF.<year>.file``), so the cut applied to
    the jets and the SF applied to them always refer to the same tagger and
    campaign. The BTV file exposes the working-point values under a
    ``<tagger>_wp_values`` correction (see ``btagging.btag_wp_values_map`` in the parameters YAML).

    Args:
        params: PocketCoffea parameters (with the ``jet_scale_factors`` section).
        year: data-taking year key used to index ``jet_scale_factors.btagSF``.
        wp: working-point name (e.g. ``"L"``, ``"M"``, ``"T"``).
        tagger: b-tag discriminant branch (e.g. ``"btagPNetB"``), selecting which
            per-tagger ``_wp_values`` correction to read.

    Returns:
        float: the discriminant cut value for the working point.
    """
    btagSF = params["jet_scale_factors"]["btagSF"][year]
    cset = load_correction_set(btagSF["file"])
    wp_values_map = params["btagging"]["btag_wp_values_map"]
    corr_name = wp_values_map.get(tagger)
    if corr_name is None:
        raise KeyError(
            f"No BTV working-point-values correction is known for tagger '{tagger}'. "
            f"Known taggers: {sorted(wp_values_map)}."
        )
    if corr_name not in cset:
        raise KeyError(
            f"Correction '{corr_name}' not found in b-tagging file "
            f"'{btagSF['file']}'. Available corrections: {list(cset)}."
        )
    return float(cset[corr_name].evaluate(wp))


def get_btag_working_point(params, year, wp="L", tagger=None):
    """Resolve the b-tag discriminant branch and its working-point cut.

    The discriminant branch (what to cut on) comes from the ``btagging``
    parameters, while the cut value is read directly from the BTV correctionlib
    JSON via :func:`get_btag_wp_score`, so it always matches the tagger and
    campaign used for the shape SF.

    Args:
        params: PocketCoffea parameters (``btagging`` and ``jet_scale_factors``).
        year: data-taking year key used to index the parameters.
        wp: working-point name (e.g. ``"L"``, ``"M"``, ``"T"``); default loose.
        tagger: b-tag discriminant branch. When ``None`` it is taken from
            ``btagging.working_point.<year>.btagging_algorithm``.

    Returns:
        tuple(str, float): the tagger branch and its WP cut value.
    """
    wp_params = params["btagging"]["working_point"][year]
    if tagger is None:
        tagger = wp_params["btagging_algorithm"]
    return tagger, get_btag_wp_score(params, year, wp, tagger)


def _resolve_btag_threshold(
    params, year, btag_algorithm=None, btag_wp=None, btag_score=None
):
    """Resolve the ``(tagger, threshold)`` to cut on.

    Args:
        params: PocketCoffea parameters (with the ``btagging`` section).
        year: data-taking year key.
        btag_algorithm: discriminant branch; defaults to the tagger in params.
        btag_wp: working-point name; defaults to loose ``"L"``.
        btag_score: raw threshold value, mutually exclusive with ``btag_wp``.

    Returns:
        tuple(str, float): the tagger branch and the numeric threshold.
    """
    if btag_score is not None:
        if btag_wp is not None:
            raise ValueError("Pass only one of `btag_wp` or `btag_score`.")
        tagger = btag_algorithm
        if tagger is None:
            tagger = params["btagging"]["working_point"][year]["btagging_algorithm"]
        return tagger, btag_score
    return get_btag_working_point(params, year, btag_wp or "L", btag_algorithm)


def _first_valid_jets(collections):
    """Reduce a fallback chain to one collection, per jet.

    Args:
        collections: a single jet collection, or an ordered list of them. For
            each jet the first collection with a valid pT (``pt > 0``) is kept;
            the last collection is used as the unconditional fallback.

    Returns:
        The resolved jet collection.
    """
    if not isinstance(collections, (list, tuple)):
        return collections
    collections = list(collections)
    result = collections[-1]
    for jets in reversed(collections[:-1]):
        result = ak.where(ak.nan_to_num(jets.pt, nan=-1) > 0, jets, result)
    return result


def merge_regressed_jets(
    jets_high_btag,
    jets_low_btag=None,
    params=None,
    year=None,
    btag_algorithm=None,
    btag_wp=None,
    btag_score=None,
):
    """Merge pT-regressed jet collections choosing, per jet, on a b-tag cut.

    Jets with a b-tag discriminant ``>=`` the threshold take ``jets_high_btag``,
    the others take ``jets_low_btag``. Taking whole collections (not just pT)
    keeps every pT-dependent field (pt, mass, systematic variations) consistent
    within a jet.

    Args:
        jets_high_btag: collection, or ordered fallback chain, for jets passing
            the b-tag cut. In a chain the first collection with a valid
            regression (``pt > 0``) is used per jet and the last one is the
            unconditional fallback (typically the standard JEC-only jets).
        jets_low_btag: same, for jets failing the cut. If ``None`` no cut is
            applied and all jets use ``jets_high_btag``.
        params: PocketCoffea parameters (needed only when a cut is applied).
        year: data-taking year key (needed only when a cut is applied).
        btag_algorithm: discriminant branch to cut on (e.g. ``"btagPNetB"``);
            defaults to the tagger in the b-tagging parameters.
        btag_wp: working-point name used as threshold; defaults to loose ``"L"``.
        btag_score: raw threshold value, mutually exclusive with ``btag_wp``.

    Returns:
        The merged jet collection.

    Examples::

        # use the regression where valid, else the standard jets
        merge_regressed_jets([jets_reg, jets_std])
        # as above, but high b-tag jets always use the regression (loose WP)
        merge_regressed_jets(jets_reg, [jets_reg, jets_std], params, year)
        # +neutrino regression for high b-tag jets, plain for the rest, medium WP
        merge_regressed_jets([jets_nu, jets_noNu, jets_std], [jets_noNu, jets_std],
                             params, year, btag_algorithm="btagPNetB", btag_wp="M")
    """
    high = _first_valid_jets(jets_high_btag)
    if jets_low_btag is None:
        return high
    low = _first_valid_jets(jets_low_btag)

    tagger, threshold = _resolve_btag_threshold(
        params, year, btag_algorithm, btag_wp, btag_score
    )
    # the b-tag score is unchanged by the regression -> read it from any candidate
    ref_jets = (
        jets_high_btag[0]
        if isinstance(jets_high_btag, (list, tuple))
        else jets_high_btag
    )
    return ak.where(ref_jets[tagger] >= threshold, high, low)


def CvsLsorted(jets,temp=None):    
    if temp is not None:
        raise NotImplementedError(f"Using the tagger name while calling `CvsLsorted` is deprecated. Please use `jet_tagger={temp}` as an argument to `jet_selection`.")
    return jets[ak.argsort(jets["btagCvL"], axis=1, ascending=False)]

def ProbBsorted(jets,temp=None):    
    if temp is not None:
        raise NotImplementedError(f"Using the tagger name while calling `ProbBsorted` is deprecated. Please use `jet_tagger={temp}` as an argument to `jet_selection`.")
    return jets[ak.argsort(jets["btagB"], axis=1, ascending=False)]

def CCsorted(fatjets,temp=None):    
    if temp is not None:
        raise NotImplementedError(f"Using the tagger name while calling `CCsorted` is deprecated. Please use `jet_tagger={temp}` as an argument to `jet_selection`.")
    return fatjets[ak.argsort(fatjets["btagCC"], axis=1, ascending=False)]

def get_dijet(jets, taggerVars=True, remnant_jet = False):
    if isinstance(taggerVars,str):
        raise NotImplementedError(f"Using the tagger name while calling `get_dijet` is deprecated. Please use `jet_tagger={taggerVars}` as an argument to `jet_selection`.")
    
    fields = {
        "pt": 0.,
        "eta": 0.,
        "phi": 0.,
        "mass": 0.,
    }
    
    if remnant_jet:
        fields_remnant = {
        "pt": 0.,
        "eta": 0.,
        "phi": 0.,
        "mass": 0.,
    }

    jets = ak.pad_none(jets, 2)
    njet = ak.num(jets[~ak.is_none(jets, axis=1)])
    
    dijet = jets[:, 0] + jets[:, 1]
    if remnant_jet:
        remnant = jets[:, 2:]

    for var in fields.keys():
        fields[var] = ak.where(
            (njet >= 2),
            getattr(dijet, var),
            fields[var]
        )
        
    if remnant_jet:
        for var in fields_remnant.keys():
            fields_remnant[var] = ak.where(
                (njet > 2),
                ak.sum(getattr(remnant, var), axis=1),
                fields_remnant[var]
            )

    fields["deltaR"] = ak.where( (njet >= 2), jets[:,0].delta_r(jets[:,1]), -1)
    fields["deltaPhi"] = ak.where( (njet >= 2), abs(jets[:,0].delta_phi(jets[:,1])), -1)
    fields["deltaEta"] = ak.where( (njet >= 2), abs(jets[:,0].eta - jets[:,1].eta), -1)
    fields["j1Phi"] = ak.where( (njet >= 2), jets[:,0].phi, -1)
    fields["j2Phi"] = ak.where( (njet >= 2), jets[:,1].phi, -1)
    fields["j1pt"] = ak.where( (njet >= 2), jets[:,0].pt, -1)
    fields["j2pt"] = ak.where( (njet >= 2), jets[:,1].pt, -1)
    fields["j1eta"] = ak.where( (njet >= 2), jets[:,0].eta, -1)
    fields["j2eta"] = ak.where( (njet >= 2), jets[:,1].eta, -1)
    fields["j1mass"] = ak.where( (njet >= 2), jets[:,0].mass, -1)
    fields["j2mass"] = ak.where( (njet >= 2), jets[:,1].mass, -1)


    if taggerVars:
        '''This dijet fuction should work for GenJets as well. But the btags are not available for them
        Thus, one has to check if a Jet is a GenJet or reco Jet. The jetId variable is only available in reco Jets'''
        fields["j1CvsL"] = ak.where( (njet >= 2), jets[:,0]["btagCvL"], -1)
        fields["j2CvsL"] = ak.where( (njet >= 2), jets[:,1]["btagCvL"], -1)
        fields["j1CvsB"] = ak.where( (njet >= 2), jets[:,0]["btagCvB"], -1)
        fields["j2CvsB"] = ak.where( (njet >= 2), jets[:,1]["btagCvB"], -1)
    
    dijet = ak.zip(fields, with_name="PtEtaPhiMCandidate")
    if remnant_jet:
        remnant = ak.zip(fields_remnant, with_name="PtEtaPhiMCandidate")

    if not remnant_jet:
        return dijet
    else:
        return dijet, remnant


# JER smearing node, identical to jer_smear.json of the JERC application tutorial
# (https://gitlab.cern.ch/cms-analysis/jme/jerc-application-tutorial).
# GenPt selects the method: GenPt < 0 (bin [-1, 0)) -> stochastic smearing with a hashprng
# random number; GenPt >= 0 (bin [0, 1), clamped above) -> scaling with the matched gen pt.
# Therefore "no match" MUST be encoded as GenPt = -1: GenPt = 0 selects the scaling
# formula and returns 1 + (sf - 1) * (pt - 0) / pt = sf.
JERSMEAR_SCHEMA = {
    "name": "JERSmear",
    "description": "Jet smearing tool",
    "inputs": [
        {"name": "JetPt", "type": "real"},
        {"name": "JetEta", "type": "real"},
        {
            "name": "GenPt",
            "type": "real",
            "description": "matched GenJet pt, or -1 if no match",
        },
        {"name": "Rho", "type": "real", "description": "entropy source"},
        {"name": "EventID", "type": "int", "description": "entropy source"},
        {
            "name": "JER",
            "type": "real",
            "description": "Jet energy resolution",
        },
        {
            "name": "JERsf",
            "type": "real",
            "description": "Jet energy resolution scale factor",
        },
    ],
    "output": {"name": "smear", "type": "real"},
    "version": 1,
    "data": {
        "nodetype": "binning",
        "input": "GenPt",
        "edges": [-1, 0, 1],
        "flow": "clamp",
        "content": [
            # stochastic
            {
                # rewrite gen_pt with a random gaussian
                "nodetype": "transform",
                "input": "GenPt",
                "rule": {
                    "nodetype": "hashprng",
                    "inputs": ["JetPt", "JetEta", "Rho", "EventID"],
                    "distribution": "normal",
                },
                "content": {
                    "nodetype": "formula",
                    # TODO min jet pt?
                    "expression": "1+sqrt(max(x*x - 1, 0)) * y * z",
                    "parser": "TFormula",
                    # now gen_pt is actually the output of hashprng
                    "variables": ["JERsf", "JER", "GenPt"],
                },
            },
            # deterministic
            {
                "nodetype": "formula",
                # TODO min jet pt?
                "expression": "1+(x-1)*(y-z)/y",
                "parser": "TFormula",
                "variables": ["JERsf", "JetPt", "GenPt"],
            },
        ],
    },
}


@functools.lru_cache(maxsize=None)
def get_jer_correction_set(jer_json, jer_tags):
    # learned from: https://github.com/cms-nanoAOD/correctionlib/issues/130
    # Cached per process by (jer_json, jer_tags): the JSON is parsed and the JERSmear
    # evaluator built once. jer_tags is a tuple (hashable). The parsed schema is filtered
    # in place, but that happens on this local object; the returned evaluator is read-only,
    # so caching it does not share the mutated schema with any other consumer.
    with gzip.open(jer_json) as fin:
        cset = CorrectionSet.parse_raw(fin.read())
    cset.corrections = [
        c
        for c in cset.corrections
        if c.name
        in jer_tags
    ]
    cset.compound_corrections = []
    cset.corrections.append(Correction.parse_obj(JERSMEAR_SCHEMA))
    ceval = cset.to_evaluator()
    return ceval

def get_jersmear(_eval_dict, _ceval, _jer_sf_tag, _syst="nom"):
    _eval_dict.update({"systematic": _syst})
    _inputs_jer_sf = [_eval_dict[input.name] for input in _ceval[_jer_sf_tag].inputs]
    _jer_sf = _ceval[_jer_sf_tag].evaluate(*_inputs_jer_sf)
    _eval_dict.update({"JERsf": _jer_sf})
    _inputs = [_eval_dict[input.name] for input in _ceval["JERSmear"].inputs]
    _jersmear = _ceval["JERSmear"].evaluate(*_inputs)
    return _eval_dict, _jersmear


def safe_jersmear(smear):
    # As in the JERC reference implementation: a non-finite or non-positive smear factor
    # (a large negative random number on a low-pt jet) is replaced by 1.
    return np.where(np.isfinite(smear) & (smear > 0), smear, 1.0)


def get_jersmear_SFunc(_eval_dict, _ceval, _jer_sf_tag, syst_tag=None):
    # Getting JER SFs
    _inputs_jer_sf = [_eval_dict[input.name] for input in _ceval[_jer_sf_tag].inputs]
    _jer_sf = _ceval[_jer_sf_tag].evaluate(*_inputs_jer_sf)
    _eval_dict.update({"JERsf": _jer_sf})

    # Applying the smearing using the SFs (nominal)
    _inputs = [_eval_dict[input.name] for input in _ceval["JERSmear"].inputs]
    _jersmear = _ceval["JERSmear"].evaluate(*_inputs)

    if not syst_tag:
        return _jersmear
    
    # Getting SFuncertainties
    _inputs_jer_syst = [_eval_dict[input.name] for input in _ceval[syst_tag].inputs]
    _sf_unc = _ceval[syst_tag].evaluate(*_inputs_jer_syst)

    # Calculating up shift 
    SF_up = _jer_sf * (1 + _sf_unc)
    _eval_dict.update({"JERsf": SF_up})
    _inputs = [_eval_dict[input.name] for input in _ceval["JERSmear"].inputs]
    _jersmear_up = _ceval["JERSmear"].evaluate(*_inputs)

    # Calculating down shift 
    SF_down = _jer_sf * (1 - _sf_unc)
    _eval_dict.update({"JERsf": SF_down})
    _inputs = [_eval_dict[input.name] for input in _ceval["JERSmear"].inputs]
    _jersmear_down = _ceval["JERSmear"].evaluate(*_inputs)

    return _jersmear, _jersmear_up, _jersmear_down

def abs_eta_in_regions(eta, regions):
    """Mask of the objects with |eta| in any of the ``[eta_min, eta_max)`` regions."""
    abs_eta = np.abs(eta)
    mask = ak.zeros_like(abs_eta, dtype=bool)
    for eta_min, eta_max in regions:
        mask = mask | ((abs_eta >= eta_min) & (abs_eta < eta_max))
    return mask


def get_jets_mitigation(mitigation_cfg, name, year, jet_type=None):
    """Configuration of the jets mitigation ``name`` active for ``year``.

    ``mitigation_cfg`` is ``params.jets_calibration.jets_mitigation``.
    Returns ``None`` if the mitigation is switched off (its ``apply`` key), if ``jet_type``
    is given and not listed in ``jet_types``, or if no |eta| region is defined for the year.
    ``jet_type`` is given by the ``JetsCalibrator`` mitigations (``jer_genmatched_only``,
    ``residual_pt_floor``), the only ones restricted to ``jet_types``; the selection
    mitigations are applied to every AK4 jet collection by :func:`jet_selection`.
    """
    if mitigation_cfg is None or name not in mitigation_cfg:
        return None
    cfg = mitigation_cfg[name]
    if not cfg.get("apply", False):
        return None
    if jet_type is not None and jet_type not in mitigation_cfg.get("jet_types", []):
        return None
    if not cfg.get("eta_regions", {}).get(str(year)):
        return None
    return cfg


def jet_mitigations_mask(jets, mitigation_cfg, year):
    """Mask of the jets passing the jet selection mitigations switched on in
    ``mitigation_cfg`` (``params.jets_calibration.jets_mitigation``):

    - ``pt_cut_HE``, ``pt_cut_HF``: reject the jets with
      pt < ``pt_min`` in the |eta| regions defined for ``year``;
    - ``raw_factor_cut``: reject the jets with rawFactor > ``max_raw_factor``, i.e. with an
      anomalously large JEC (L2Relative asymptotic behaviour in some Run3 samples).
    """
    mask = ak.ones_like(jets.pt, dtype=bool)
    for name in ("pt_cut_HE", "pt_cut_HF"):
        cfg = get_jets_mitigation(mitigation_cfg, name, year)
        if cfg is not None:
            mask = mask & ~(abs_eta_in_regions(jets.eta, cfg.eta_regions[str(year)]) & (jets.pt < cfg.pt_min))
    if mitigation_cfg is not None and mitigation_cfg.get("raw_factor_cut", {}).get("apply", False):
        mask = mask & (jets.rawFactor <= mitigation_cfg.raw_factor_cut.max_raw_factor)
    return mask


def jec_by_level(cset, jec_tag, levels, jet_type, eval_dict, residual_pt_floor=None):
    """Total JEC factor obtained applying the single JEC ``levels`` one after the other.

    This reproduces the chaining of the compound correction (``input_op='*'``,
    ``inputs_update=['JetPt']``, ``output_op='*'``): each level is evaluated on the running,
    partially-corrected pt, its factor is multiplied into the total correction, and the
    updated pt is fed to the next level.
    The pt at which a level is *evaluated* can differ from the pt the correction
    *propagates* on: with ``residual_pt_floor`` (dict with ``level``, ``pt_min`` and the
    flat jet ``mask``), the level ``level`` is evaluated at ``pt_min`` for the masked jets
    with running pt < ``pt_min``, while the running pt is still multiplied by that factor.
    """
    jet_pt_prop = eval_dict["JetPt"]
    corr_total = ak.ones_like(jet_pt_prop)
    for level in levels:
        tag_jec_level = "_".join([jec_tag, level, jet_type])
        # single JEC levels live among the regular corrections; keep a compound
        # fallback in case a configured "level" is itself a compound correction
        if tag_jec_level in list(cset.keys()):
            sf = cset[tag_jec_level]
        elif tag_jec_level in list(cset.compound.keys()):
            sf = cset.compound[tag_jec_level]
        else:
            print("CONFIG ERROR: No JEC correction for level!")
            print("Tag=", tag_jec_level, "\n cset keys:", list(cset.keys()),
                  "\n compound keys:", list(cset.compound.keys()))
            raise Exception(f"[No JEC correction: {tag_jec_level} - Level: {level}]")

        jet_pt_eval = jet_pt_prop
        if residual_pt_floor is not None and level == residual_pt_floor["level"]:
            pt_min = residual_pt_floor["pt_min"]
            jet_pt_eval = ak.where(
                residual_pt_floor["mask"] & (jet_pt_prop < pt_min), pt_min, jet_pt_prop
            )
        eval_dict["JetPt"] = jet_pt_eval
        factor = sf.evaluate(*[eval_dict[input.name] for input in sf.inputs])
        corr_total = corr_total * factor
        jet_pt_prop = jet_pt_prop * factor
    return corr_total


def jet_correction_corrlib(
    calib_params,
    variations,
    events,
    jet_type,
    jet_coll_name,
    chunk_metadata,
    nano_version,
    apply_jer=True,
    jec_syst=True,
    jets_mitigation=None,
):
    """JEC (+ JER and JES/JER systematics on MC) with correctionlib.

    ``calib_params['level']`` is the compound correction name (e.g. ``L1L2L3Res``), or,
    with ``calib_params['by_level'] = True``, a list of single JEC levels (e.g.
    ``['L1FastJet', 'L2Relative', 'L3Absolute', 'L2L3Residual']``) applied one by one
    (see :func:`jec_by_level`).
    ``jets_mitigation`` is ``params.jets_calibration.jets_mitigation``: the
    ``jer_genmatched_only`` (MC) and ``residual_pt_floor`` (data) mitigations are applied
    if switched on for this year and jet type.
    """
    isMC = chunk_metadata["isMC"]
    year = chunk_metadata["year"]
    era = chunk_metadata["era"]

    json_path = calib_params["json_path"]
    jer_tag = None
    if isMC:
        jec_tag = calib_params['jec_mc'] 
        jer_tag = calib_params['jer']
    else:
        if type(calib_params['jec_data'])==str:
            jec_tag = calib_params['jec_data']
        else:
            jec_tag = calib_params['jec_data'][chunk_metadata["era"]]
    
    level = calib_params['level']  # e.g. 'L1L2L3' for MC, 'L1L2L3Residual' for data
    by_level = calib_params.get("by_level", False)
    if by_level and isinstance(level, str):
        raise Exception(
            f"[jet_correction_corrlib] with by_level=True 'level' must be a list of single JEC levels "
            f"(e.g. ['L1FastJet', 'L2Relative', 'L3Absolute', 'L2L3Residual']), got the "
            f"string '{level}'. Set by_level=False for the compound correction."
        )
    if not by_level and not isinstance(level, str):
        raise Exception(
            f"[jet_correction_corrlib] 'level' is the list {list(level)}: set by_level=True to apply "
            f"the single JEC levels one by one, or give the compound correction name (e.g. 'L1L2L3Res')."
        )

    # jets mitigations active for this year and jet type
    jer_genmatched_only = residual_pt_floor = None
    if isMC:
        jer_genmatched_only = get_jets_mitigation(
            jets_mitigation, "jer_genmatched_only", year, jet_type)
    else:
        residual_pt_floor = get_jets_mitigation(
            jets_mitigation, "residual_pt_floor", year, jet_type)
        if residual_pt_floor is not None and not by_level:
            raise Exception(
                f"[jet_correction_corrlib] the residual_pt_floor jets mitigation needs the JEC "
                f"applied by level: set by_level=True and level=[L1FastJet, L2Relative, L3Absolute, "
                f"L2L3Residual] in the jets calibration parameters of {jet_type} for {year}."
            )

    # no jer and variations applied on data
    apply_jes = True
    jes_syst = jer_syst = False
    if isMC:
        if jec_syst:
            jes_syst = True
            if "JER" in variations:
                jer_syst = True
    else:
        apply_jer = False

    if jer_syst and not apply_jer: 
        raise Exception(
            f"JER systematics can only be applied, "
            "if nominal JER shifts are applied aswell, "
            "which is turned off for collection {jet_coll_name}")

    # get the correction sets
    cset = load_correction_set(json_path)

    # prepare inputs
    # no need of copies
    jets_jagged = events[jet_coll_name]
    counts = ak.num(jets_jagged)

    nano_version = chunk_metadata.get("nano_version", 9)
    rho = get_rho(events, nano_version)
    # Add variables needed for JEC and JER corrections (e.g. pt_raw, mass_raw, pt_gen, event_rho).
    # JME gen matching for the JER: dR < R/2 on top of the NanoAOD genJetIdx match; -1 = no match.
    cone = 0.8 if jet_type.startswith("AK8") else 0.4
    jets_jagged = add_jec_variables(jets_jagged, rho, isMC, gen_match_dr=cone / 2, nomatch_value=-1.0)

    if ("event_id" not in jets_jagged.fields) and (apply_jer or jer_syst):
        jets_jagged["event_id"] = ak.ones_like(jets_jagged.pt) * events.event
    if ("run_nr" not in jets_jagged.fields):
        jets_jagged["run_nr"] = ak.ones_like(jets_jagged.pt) * events.run

    # flatten
    jets = ak.flatten(jets_jagged)

    # Prevent jets from having a phi larger than pi (which is non-physical and should stem from rounded floating-points in NanoAOD
    phi_limit = np.pi
    jets = ak.with_field(jets, np.clip(jets.phi, -phi_limit, phi_limit), "phi")

    # evaluate dictionary
    eval_dict = {
        "JetPt": jets.pt_raw,
        "JetEta": jets.eta,
        "JetPhi": jets.phi,
        "Rho": jets.event_rho,
        "JetA": jets.area,
        "run": jets.run_nr
    }

    # jes central
    if apply_jes:
        if by_level:
            if residual_pt_floor is not None:
                residual_pt_floor = {
                    "level": residual_pt_floor["level"],
                    "pt_min": residual_pt_floor["pt_min"],
                    "mask": abs_eta_in_regions(jets.eta, residual_pt_floor["eta_regions"][str(year)]),
                }
            sf_value = jec_by_level(cset, jec_tag, level, jet_type, eval_dict, residual_pt_floor)
        else:
            tag_jec = "_".join([jec_tag, level, jet_type])
            # get the correction
            if tag_jec in list(cset.compound.keys()):
                sf = cset.compound[tag_jec]
            elif tag_jec in list(cset.keys()):
                sf = cset[tag_jec]
            else:
                print("CONFIG ERROR: No JEC correction!")
                print("Tag=",tag_jec, "\n cset keys:", list(cset.keys()), "\n compound keys:", list(cset.compound.keys()))
                raise Exception(f"[No JEC correction: {tag_jec} - Year: {year} - Era: {era} - Level: {level}")
            inputs = [eval_dict[input.name] for input in sf.inputs]
            sf_value = sf.evaluate(*inputs)
        # update the nominal pt and mass
        jets["pt"] = sf_value * jets["pt_raw"]
        jets["mass"] = sf_value * jets["mass_raw"]
        # total JEC factor (pt / pt_raw before the JER smearing)
        jets["jec_factor"] = sf_value

    # JER smearing factor applied on top of the JEC (1 without JER)
    jets["jer_factor"] = ak.ones_like(jets.pt)

    # The pt after the nominal JES is the input of both the JER (resolution, SF, smearing
    # seed) and the JES uncertainties, as in the JERC reference implementation.
    eval_dict.update({"JetPt": jets.pt})

    # jer central and systematics
    if apply_jer or jer_syst:
        # learned from: https://github.com/cms-nanoAOD/correctionlib/issues/130

        jer_ptres_tag = f"{jer_tag}_PtResolution_{jet_type}"
        jer_sf_tag = f"{jer_tag}_ScaleFactor_{jet_type}"

        jer_sfunc_tag = jer_sf_tag.replace("ScaleFactor", "SFUncertainty")
        ceval_jer = get_jer_correction_set(json_path, (jer_ptres_tag, jer_sf_tag, jer_sfunc_tag))

        # update evaluate dictionary
        eval_dict.update(
            {
                "GenPt": jets.pt_gen,
                "EventID": jets.event_id,
            }
        )
        # get jer pt resolution
        inputs_jer_ptres = [
            eval_dict[input.name] for input in ceval_jer[jer_ptres_tag].inputs
        ]
        jer_ptres = ceval_jer[jer_ptres_tag].evaluate(*inputs_jer_ptres)
        # update evaluate dictionary
        eval_dict.update({"JER": jer_ptres})
        # adjust pt gen: the match is used (scaling method) only if |pt - pt_gen| < 3 sigma pt,
        # otherwise GenPt = -1 selects the stochastic method in the JERSmear node.
        # Unmatched jets already carry pt_gen = -1, which stays -1 in both branches.
        eval_dict.update(
            {
                "GenPt": np.where(
                    np.abs(eval_dict["JetPt"] - eval_dict["GenPt"])
                    < 3 * eval_dict["JetPt"] * eval_dict["JER"],
                    eval_dict["GenPt"],
                    -1.0,
                ),
            }
        )
        # jets mitigation: smear only the gen-matched jets in the |eta| regions,
        # i.e. no stochastic smearing (GenPt = -1) there
        no_smear = None
        if jer_genmatched_only is not None:
            no_smear = abs_eta_in_regions(
                jets.eta, jer_genmatched_only["eta_regions"][str(year)]
            ) & (eval_dict["GenPt"] < 0)

        def _safe_jersmear(smear):
            smear = safe_jersmear(smear)
            return smear if no_smear is None else ak.where(no_smear, 1.0, smear)

        if apply_jer:
            if jer_syst:
                jersmear, jersmear_up, jersmear_down = map(
                    _safe_jersmear, get_jersmear_SFunc(eval_dict, ceval_jer, jer_sf_tag, syst_tag=jer_sfunc_tag))
                # jer nominal
                jets["pt_jer"] = jets.pt * jersmear
                jets["mass_jer"] = jets.mass * jersmear
                # jer up
                jets["pt_JER_up"] = jets.pt * jersmear_up
                jets["mass_JER_up"] = jets.mass * jersmear_up
                # jer down
                jets["pt_JER_down"] = jets.pt * jersmear_down
                jets["mass_JER_down"] = jets.mass * jersmear_down
            else:
                jersmear = _safe_jersmear(get_jersmear_SFunc(eval_dict, ceval_jer, jer_sf_tag))
                jets["pt_jer"] = jets.pt * jersmear
                jets["mass_jer"] = jets.mass * jersmear
            
            # to avoid the sf: jer*jer_up or jer*jer_down, update the jer pt/mass after calculation of the jer up/down
            jets["pt"] = jets["pt_jer"]
            jets["mass"] = jets["mass_jer"]
            jets["jer_factor"] = jersmear

    # jes systematics: the uncertainty is evaluated at the pt after the nominal JES
    # (eval_dict["JetPt"], not the smeared pt) and applied on the smeared pt, so the JES
    # variations carry the same nominal JER smearing (same random number) as the nominal.
    if jes_syst:
        # loop over all JES variations
        jes_strings = [s[4:] for s in variations if s.startswith("JES")]
        for jes_vari in jes_strings:
            # If Regrouped variations are wanted, the Regrouped_ name must be used in the config
            tag_jec_syst = "_".join([jec_tag, jes_vari, jet_type])
            try:
                sf = cset[tag_jec_syst]
            except:
                raise Exception(
                    f"[ jerc_jet ] No JEC systematic: {tag_jec_syst} - Year: {year} - Era: {era}"
                )
            # systematics
            inputs = [eval_dict[input.name] for input in sf.inputs]
            sf_delta = sf.evaluate(*inputs)

            # divide by correction since it is already applied before
            corr_up_variation = 1 + sf_delta
            corr_down_variation = 1 - sf_delta

            jets[f"pt_JES_{jes_vari}_up"] = jets.pt * corr_up_variation
            jets[f"pt_JES_{jes_vari}_down"] = jets.pt * corr_down_variation
            jets[f"mass_JES_{jes_vari}_up"] = jets.mass * corr_up_variation
            jets[f"mass_JES_{jes_vari}_down"] = jets.mass * corr_down_variation
    jets_jagged = ak.unflatten(jets, counts)
    return jets_jagged


def jet_correction_corrlib_bylevel(calib_params, *args, **kwargs):
    """By-level variant of :func:`jet_correction_corrlib`: ``calib_params['level']`` is a
    list of single JEC levels applied one after the other (see :func:`jec_by_level`)."""
    return jet_correction_corrlib({**calib_params, "by_level": True}, *args, **kwargs)


def msoftdrop_correction(
    calib_params,
    variations,
    events,
    subjet_type,
    jet_coll_name,
    chunk_metadata,
    nano_version,
    jec_syst=True,
):
    """Apply softdrop mass correction to large-radius jets (FatJet) using correctionlib.
    The correction consists in applying AK4 jet corrections to the subjets of the large-radius jets.
    The corrected softdrop mass is computed as the invariant mass of the two corrected subjets.
    Only the JES correction and variations are applied, while the JER correction is not applied to the subjets."""

    assert jet_coll_name in ["FatJet"], f"{jet_coll_name} collection cannot be calibrated. The softdrop mass correction can be applied only on large-radius jets."
    assert subjet_type in ["AK4PFchs", "AK4PFPuppi"], f"{subjet_type} subjet type cannot be calibrated. The subjets can be calibrated only using corrections of type AK4PFchs or AK4PFPuppi."
    isMC = chunk_metadata["isMC"]
    year = chunk_metadata["year"]
    era = chunk_metadata["era"]

    json_path = calib_params["json_path"]
    if isMC:
        jec_tag = calib_params['jec_mc'] 
    else:
        if type(calib_params['jec_data'])==str:
            jec_tag = calib_params['jec_data']
        else:
            jec_tag = calib_params['jec_data'][chunk_metadata["era"]]
    
    level = calib_params['level']  # e.g. 'L1L2L3' for MC, 'L1L2L3Residual' for data

    # no jer and variations applied on data
    apply_jes = True
    jes_syst = False
    if isMC:
        if jec_syst:
            jes_syst = True

    tag_jec = "_".join([jec_tag, level, subjet_type])

    # get the correction sets
    cset = load_correction_set(json_path)

    # prepare inputs
    jets_jagged = events[jet_coll_name]
    counts = ak.num(jets_jagged)

    # Create new branch for jets to store the event and run number
    jets_jagged["event_id"] = ak.ones_like(jets_jagged.pt) * events.event
    jets_jagged["run_nr"] = ak.ones_like(jets_jagged.pt) * events.run

    nano_version = chunk_metadata.get("nano_version", 9)
    rho = get_rho(events, nano_version)

    jets_jagged["rho"] = ak.ones_like(jets_jagged.pt) * rho

    # Early return if no jets in any event
    if ak.sum(counts) == 0:
        return jets_jagged
    
    # Create mask for events that have jets
    events_have_jets = counts > 0
    
    # Only process events that have jets
    if not ak.any(events_have_jets):
        return jets_jagged
    
    # Check which jets have subjets and msoftdrop > 0: this are the only jets that will be corrected
    has_subjets_per_jet = (ak.count(jets_jagged.subjets.pt, axis=-1) > 0) & (jets_jagged.msoftdrop > 0)

    # Check which events have at least one jet with subjets
    events_have_jets_with_subjets = ak.any(has_subjets_per_jet, axis=1) & events_have_jets
    
    if not ak.any(events_have_jets_with_subjets):
        return jets_jagged
    
    # Only process subjets from jets that actually have them
    # Use ak.mask to filter out jets without subjets, avoiding None values
    jets_with_subjets = ak.mask(jets_jagged, has_subjets_per_jet)
    
    # Get only the valid (non-None) jets for processing
    valid_jets = jets_with_subjets[~ak.is_none(jets_with_subjets, axis=1)]
    valid_indices = ak.local_index(jets_with_subjets, axis=1)[~ak.is_none(jets_with_subjets, axis=1)]

    # Only proceed if there are valid jets with subjets
    if ak.sum(ak.num(valid_jets)) == 0:
        return jets_jagged
    
    # flatten jet collection (only jets with subjets)
    jets_flat = ak.flatten(valid_jets)
    counts_valid = ak.num(valid_jets)
    
    # get subjets from valid jets only
    subjets_jagged = jets_flat.subjets
    # mask None subjets (in case some jets have no subjets)
    subjets_jagged = subjets_jagged[~ak.is_none(subjets_jagged, axis=1)]
    # get counts before flattening subjets
    counts_subjet = ak.num(subjets_jagged)

    # Create new branches for subjets to store the event and run number and the event rho
    # and broadcast event variables to subjets
    event_variables = ["event_id", "run_nr", "rho"]
    for var in event_variables:
        if var in jets_flat.fields:
            subjets_jagged[var] = ak.ones_like(subjets_jagged.pt) * jets_flat[var]

    subjets_jagged = add_jec_variables_subjet(subjets_jagged, subjets_jagged["rho"], isMC)

    # flatten subjet collection
    subjets = ak.flatten(subjets_jagged)

    # Prevent jets from having a phi larger than pi (which is non-physical and should stem from rounded floating-points in NanoAOD
    phi_limit = np.pi
    subjets = ak.with_field(subjets, np.clip(subjets.phi, -phi_limit, phi_limit), "phi")

    # evaluate dictionary
    # The jet area is needed only for L1 corrections, but for PUPPI jets this correction is not derived
    # It is safe to apply L1L2L3 corrections by passing an average area of 0.5 (= π × 0.4 × 0.4) for all jets as input.
    eval_dict = {
        "JetPt": subjets.pt_raw,
        "JetEta": subjets.eta,
        "JetPhi": subjets.phi,
        "Rho": subjets.event_rho,
        "JetA": 0.5 * ak.ones_like(subjets.pt_raw), # Get "dummy" area for subjets
        "run": subjets.run_nr
    }

    # jes central
    if apply_jes:
        # get the correction
        if tag_jec in list(cset.compound.keys()):
            sf = cset.compound[tag_jec]
        elif tag_jec in list(cset.keys()):
            sf = cset[tag_jec]
        else:
            print(tag_jec, list(cset.keys()), list(cset.compound.keys()))
            raise Exception(f"[No JEC correction: {tag_jec} - Year: {year} - Era: {era} - Level: {level}")
        inputs = [eval_dict[input.name] for input in sf.inputs]
        sf_value = sf.evaluate(*inputs)
        # update the nominal pt and mass
        subjets["pt"] = sf_value * subjets["pt_raw"]
        subjets["mass"] = sf_value * subjets["mass_raw"]

    # jes systematics
    if jes_syst:
        # update evaluate dictionary
        eval_dict.update({"JetPt": subjets.pt})
        # loop over all JES variations
        jes_strings = [s[4:] for s in variations if s.startswith("JES")]
        for jes_vari in jes_strings:
            # If Regrouped variations are wanted, the Regrouped_ name must be used in the config
            tag_jec_syst = "_".join([jec_tag, jes_vari, subjet_type])
            try:
                sf = cset[tag_jec_syst]
            except:
                raise Exception(
                    f"[ jerc_jet ] No JEC systematic: {tag_jec_syst} - Year: {year} - Era: {era}"
                )
            # systematics
            inputs = [eval_dict[input.name] for input in sf.inputs]
            sf_delta = sf.evaluate(*inputs)

            # divide by correction since it is already applied before
            corr_up_variation = 1 + sf_delta
            corr_down_variation = 1 - sf_delta

            subjets[f"pt_JES_{jes_vari}_up"] = subjets.pt * corr_up_variation
            subjets[f"pt_JES_{jes_vari}_down"] = subjets.pt * corr_down_variation
            subjets[f"mass_JES_{jes_vari}_up"] = subjets.mass * corr_up_variation
            subjets[f"mass_JES_{jes_vari}_down"] = subjets.mass * corr_down_variation
    
    # Reconstruct subjets back to jagged array
    subjets_jagged_corrected = ak.unflatten(subjets, counts_subjet)
    
    # Compute corrected softdrop mass from corrected subjets
    # This has the shape of valid_jets (jets with subjets)
    corrected_msoftdrop_for_valid_jets = subjets_jagged_corrected.sum(axis=-1).mass
    
    # Unflatten corrected msoftdrop to match the valid_jets structure
    corrected_msoftdrop_for_valid_jets = ak.unflatten(corrected_msoftdrop_for_valid_jets, counts_valid)
    
    # Now we need to map this back to the original jets_jagged structure
    # Create a masked array with the same structure as jets_jagged but with corrected values
    # where jets have subjets, and None elsewhere
    corrected_msoftdrop_masked = ak.copy(jets_with_subjets.msoftdrop)  # This has None for jets without subjets

    corrected_msoftdrop_masked = replace_at_indices(
        ak.Array(corrected_msoftdrop_masked, behavior={}),
        ak.Array(valid_indices, behavior={}),
        ak.Array(corrected_msoftdrop_for_valid_jets, behavior={}),
        array_builder=ak.ArrayBuilder()
    ).snapshot()
    
    # Finally, use ak.where to replace None values in the corrected softdrop mass with the original msoftdrop values
    # None values happen when the msoftdrop mass = -1 in the NanoAOD
    # nan values also need to be removed
    new_msoftdrop = ak.where(
        ak.is_none(corrected_msoftdrop_masked, axis=-1),
        jets_jagged.msoftdrop,
        corrected_msoftdrop_masked
    )
    new_msoftdrop = ak.where(
        np.isnan(new_msoftdrop),
        jets_jagged.msoftdrop,
        new_msoftdrop
    )
    jets_jagged["msoftdrop"] = new_msoftdrop

    # N.B.: to be tested yet: JES variations on msoftdrop
    #if jes_syst:
    #    for jes_vari in jes_strings:
    #        for shift in ["up", "down"]:
    #            subjets_jagged_corrected_varied = ak.zip({
    #                "pt": subjets_jagged_corrected[f"pt_JES_{jes_vari}_{shift}"],
    #                "mass": subjets_jagged_corrected[f"mass_JES_{jes_vari}_{shift}"],
    #                "eta": subjets_jagged_corrected.eta,
    #                "phi": subjets_jagged_corrected.phi,
    #                "charge": ak.zeros_like(subjets_jagged_corrected.pt)
    #            }, with_name="PtEtaPhiMCandidate")
    #            corrected_msoftdrop_for_valid_jets = subjets_jagged_corrected_varied.sum(axis=-1).mass
    #            corrected_msoftdrop_for_valid_jets = ak.unflatten(corrected_msoftdrop_for_valid_jets, counts_valid)                
    #            corrected_msoftdrop_masked = ak.copy(jets_with_subjets.msoftdrop)  # This has None for jets without subjets
    #            corrected_msoftdrop_masked = replace_at_indices(
    #                ak.Array(corrected_msoftdrop_masked, behavior={}),
    #                ak.Array(valid_indices, behavior={}),
    #                ak.Array(corrected_msoftdrop_for_valid_jets, behavior={})
    #            ).snapshot()
    #            
    #            # Finally, use ak.where to replace None values in the corrected softdrop mass with the original msoftdrop values
    #            # None values happen when the msoftdrop mass = -1 in the NanoAOD
    #            # nan values also need to be removed
    #            new_msoftdrop = ak.where(
    #                ak.is_none(corrected_msoftdrop_masked, axis=-1),
    #                jets_jagged.msoftdrop,
    #                corrected_msoftdrop_masked
    #            )
    #            new_msoftdrop = ak.where(
    #                np.isnan(new_msoftdrop),
    #                jets_jagged.msoftdrop,
    #                new_msoftdrop
    #            )
    #            jets_jagged[f"msoftdrop_JES_{jes_vari}_{shift}"] = new_msoftdrop

    return jets_jagged


# Name of the field the JetsCalibrator writes on the jet collection to record the
# permutation applied when it re-sorts the jets by corrected pt.
JET_SORTIDX_FIELD = "pocket_sortidx"


def jets_in_original_order(jets, sortidx_field=JET_SORTIDX_FIELD):
    '''Return the jet collection in its original (NanoAOD) order.

    The ``JetsCalibrator`` re-sorts the jet collection by the corrected pt (for both the
    nominal and the systematic variations) and records the applied permutation as the
    ``sortidx_field`` field of the collection. Per-jet indices carried by other
    collections (e.g. ``Electron.jetIdx`` / ``Muon.jetIdx``) point into the *original*
    NanoAOD order, so consumers that look a jet up by such an index must first undo the
    re-sorting. Applying ``argsort`` to the stored permutation inverts it and restores the
    original order.

    If the field is absent (no calibrator re-sorting was applied, e.g. sorting disabled or
    a collection the calibrator did not touch) the jets are returned unchanged.
    '''
    if sortidx_field in jets.fields:
        return jets[ak.argsort(jets[sortidx_field], axis=1)]
    return jets
