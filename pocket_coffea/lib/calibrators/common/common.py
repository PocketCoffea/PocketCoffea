from ..calibrator import Calibrator
import numpy as np
import vector
import awkward as ak
import cachetools
from pocket_coffea.lib.jets import met_correction_after_jec, jet_correction_corrlib, msoftdrop_correction, JET_SORTIDX_FIELD, compute_jetId
from pocket_coffea.lib.leptons import (
    get_ele_scaled, 
    get_ele_smeared, 
    get_ele_scaled_etdependent, 
    get_ele_smeared_etdependent
    )
from pocket_coffea.utils.utils import get_nano_version
import copy
from omegaconf import OmegaConf
from pocket_coffea.lib.muon_scale_and_resolution import pt_scale, pt_resol, pt_scale_var, pt_resol_var
from pocket_coffea.utils.utils import get_nano_version
import correctionlib
from pocket_coffea.lib.correction_cache import load_correction_set

class JetsCalibrator(Calibrator):
    """
    This calibator applies the JEC to the jets and their uncertainties. 
    The set of calibrations to be applied is defined in the parameters file under the 
    `jets_calibration.collection` section.
    All the jet types that have apply_jec_MC or apply_jec_Data set to True will be calibrated.
    If the pT regression is requested for a jet type, it should be done by the JetsPtRegressionCalibrator, 
    this calibrator will raise an exception if configured to apply pT regression.
    """
    
    name = "jet_calibration"
    has_variations = True
    isMC_only = False

    def __init__(self, params, metadata, do_variations, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)
        self._year = metadata["year"]
        self.jet_calib_param = self.params.jets_calibration
        self.jets_calibrated = {}
        self.jets_calibrated_types = []
        # Map each calibrated collection name to the jet-type alias used to look up its
        # per-jet-type configuration (e.g. sort_by_pt). Filled in initialize.
        self.jetcoll_to_alias = {}
        # It is filled dynamically in the initialize method
        self.calibrated_collections = []

    def initialize(self, events):
        nano_aod_version = get_nano_version(events,self.params,self._year)
        # Load the calibration of each jet type requested by the parameters
        for jet_type, jet_coll_name in self.jet_calib_param.collection[self.year].items():
            #print("Initializing:", jet_type, jet_coll_name)
            if jet_coll_name==None:
                continue
            
            # Define the key name to get the jet corrections
            if ( ("collection_name_alias" in self.jet_calib_param) and 
                (self.year in self.jet_calib_param.collection_name_alias) and
                (jet_type in self.jet_calib_param.collection_name_alias[self.year])):
                jet_type_alias = self.jet_calib_param.collection_name_alias[self.year][jet_type]
            else:
                jet_type_alias=jet_type
            
            # Check if the pt regression is requested. If so - aplly it and continue with JECs
            if ((self.isMC and self.jet_calib_param.apply_pt_regr_MC[self.year][jet_type_alias]) 
                    or
               (not self.isMC and self.jet_calib_param.apply_pt_regr_Data[self.year][jet_type_alias])):
                # Get the regression parameters by collection if they are present
                regression_params = OmegaConf.select(self.params,
                                                     "object_preselection." + jet_coll_name + ".regression")

                # print("Applying regression, using params:", regression_params)
                # Apply the regression to the jets before the JEC
                # I'm not 100% sure a softcopy is needed here, but the apply_regression method modifies the jets
                # in place, so to be safe we make a copy. This is a soft copy, so the array data is not copied.
                # This just makes sure that the original events[jet_coll_name] is not modified.
                jets_regressed, reg_mask = self.apply_regression(copy.copy(events[jet_coll_name]), 
                                                                 jet_type, regression_params)
                # replacing the collecation in place, so that the JEC is applied to the regressed jets
                events[jet_coll_name] = jets_regressed

                
                
            # Check if the collection is enables in the parameters
            # print("Working on ", jet_type, jet_coll_name )
            # print("Alias: ", jet_type_alias)
            if self.isMC:
                if (self.jet_calib_param.apply_jec_MC[self.year][jet_type_alias] == False):
                    # If the collection is not enabled, we skip it
                    continue
            else:
                if self.jet_calib_param.apply_jec_Data[self.year][jet_type_alias] == False:
                    # If the collection is not enabled, we skip it
                    continue

            if jet_coll_name in self.jets_calibrated:
                # If the collection is already calibrated with another jet_type, raise an error for misconfiguration
                raise ValueError(f"Jet collection {jet_coll_name} is already calibrated with another jet type. " +
                                 f"Current jet type: {jet_type}. Previous jet types: {self.jets_calibrated[jet_coll_name]}")

            # register the collection as calibrated by this calibrator
            self.calibrated_collections.append(jet_coll_name)
            # remember the alias to look up the per-jet-type sort configuration later.
            # The sort permutation is stored as a field on the collection itself
            # (JET_SORTIDX_FIELD), so no separate calibrated collection is needed.
            self.jetcoll_to_alias[jet_coll_name] = jet_type_alias
            
            # print(f"Doing JECS for {jet_type}/{jet_coll_name}/{jet_type_alias}.")
            # print(f"Variations for {jet_type_alias}: {self.jet_calib_param.variations[jet_type_alias][self._year]}")
            # `by_level` in the calibration parameters selects whether the JEC is the single
            # compound correction or the list of single levels applied one by one
            corrected_jets = jet_correction_corrlib(
                calib_params=self.jet_calib_param.jet_types[jet_type_alias][self._year],
                variations=self.jet_calib_param.variations[jet_type_alias][self._year],
                events=events,
                jet_type = jet_type_alias,
                jet_coll_name=jet_coll_name,
                chunk_metadata={
                    "year": self._year,
                    "isMC": self.metadata["isMC"],
                    "era": self.metadata["era"] if "era" in self.metadata else None,
                    "nano_version": get_nano_version(events, self.params, self._year),
                },
                nano_version=nano_aod_version,
                jec_syst=self.do_variations,
                apply_jer=self.jet_calib_param.apply_jer_MC[self.year][jet_type_alias] if self.isMC else False,
                jets_mitigation=self.jet_calib_param.get("jets_mitigation"),
            )
            # update the rawFactor of the corrected jets
            #print(f"Calibrating jet collection {jet_coll_name} with jet type {jet_type} and alias {jet_type_alias}. " + f"Year: {self._year}")
            self.jets_calibrated[jet_coll_name] = ak.with_field(
                corrected_jets,
                ak.where(
                    corrected_jets.pt != 0,
                    1 - corrected_jets.pt_raw / corrected_jets.pt,
                    0,
                ),
                "rawFactor",
            )
            # Add to the list of the types calibrated
            self.jets_calibrated_types.append(jet_type)

        # Prepare the list of available variations
        # For this we just read from the parameters
        available_jet_variations = []
        for jet_type, jet_coll_name in self.jet_calib_param.collection[self.year].items():
            if jet_coll_name==None:
                continue

            # Define the key name to get the corrections
            if ((("collection_name_alias" in self.jet_calib_param) and 
                (self.year in self.jet_calib_param.collection_name_alias)) and
                (jet_type in self.jet_calib_param.collection_name_alias[self.year])):
                jet_type_alias = self.jet_calib_param.collection_name_alias[self.year][jet_type]
            else:
                jet_type_alias=jet_type
                
            if jet_type not in self.jets_calibrated_types:
                # If the jet type is not calibrated, we skip it
                continue
            if jet_type_alias in self.jet_calib_param.variations:
                if self.year not in self.jet_calib_param.variations[jet_type_alias]:
                    continue
                # If the jet type has variations, we add them to the list
                # of variations available for this calibrator
                for variation in self.jet_calib_param.variations[jet_type_alias][self.year]:
                    variation_jet_type = jet_type
                    # Check if the jet type is merged for variations
                    if (
                        "merge_collections_for_variations" in self.jet_calib_param
                        and self.year in self.jet_calib_param.merge_collections_for_variations
                    ):
                        for merged_jet_type, jets_to_merge in self.jet_calib_param.merge_collections_for_variations[self.year].items():
                            # print(f"\t Merged jet {jet_type}/{jet_type_alias}/{jet_coll_name}/{merged_jet_type} to: {jets_to_merge} for variation: {variation}")
                            if jet_type in jets_to_merge:
                                variation_jet_type = merged_jet_type
                                break
                    #print(f"Adding jet_type={jet_type} with variation_jet_type={variation_jet_type}")
                    available_jet_variations +=[
                        f"{variation_jet_type}_{variation}Up",
                        f"{variation_jet_type}_{variation}Down"
                    ]
                    # we want to vary independently each jet type
        self._variations = list(sorted(set(available_jet_variations)))  # remove duplicates

    def apply_regression(self, jets, jet_type, regression_params=None):
        """
        Apply pT regression to jets.
        
        Args:
            jets: Jets collection to apply regression on
            jet_type: Type of jet regression to apply
            regression_params: Parameters for regression selection cuts
            
        Returns:
            Dictionary with calibrated jet collection
            Mask of jets where regression was applied
        """
        # Apply regression only to specific jet types (AK4PFPuppi, AK4PFchs)
        # This check should ideally be done based on jet type parameter, but for now
        # we assume it's applied to the main Jet collection

        # Flatten jets for easier processing
        j_flat, nj = ak.flatten(jets), ak.num(jets)

        if "PNet" in jet_type:
            # Use PNet regression
            pt_raw_corr='PNetRegPtRawCorr'
            pt_raw_corr_neutrino='PNetRegPtRawCorrNeutrino'
            btag_b='btagPNetB'
            btag_cvl='btagPNetCvL'
            do_plus_neutrino = "PlusNeutrino" in jet_type
        elif "UParT" in jet_type:
            # Use UParTAK4 regression
            pt_raw_corr='UParTAK4RegPtRawCorr'
            pt_raw_corr_neutrino='UParTAK4RegPtRawCorrNeutrino'
            btag_b='btagUParTAK4B'
            btag_cvl='btagUParTAK4CvL'
            do_plus_neutrino = "PlusNeutrino" in jet_type
        else:
            raise ValueError(f"Regression algorithm {jet_type} is not supported."+
                             " Supported algorithms are: PNet, UParT.")

        # Check if required fields exist
        required_fields = ['rawFactor', pt_raw_corr, pt_raw_corr_neutrino, btag_b, btag_cvl]
        missing_fields = [field for field in required_fields if field not in j_flat.fields]

        if missing_fields:
            # If required fields are missing, raise an error
            raise ValueError(f"Missing required fields for regression: {', '.join(missing_fields)}. " +
                             "Please ensure the jets collection contains the necessary fields for regression.")

        # Get the regression factor
        if "PNet" in jet_type:
            reg_j_factor = j_flat[pt_raw_corr]
            if do_plus_neutrino:
                reg_j_factor = reg_j_factor * j_flat[pt_raw_corr_neutrino]
        elif "UParT" in jet_type:
            if do_plus_neutrino:
                reg_j_factor = j_flat[pt_raw_corr_neutrino]
            else:                
                reg_j_factor = j_flat[pt_raw_corr]

        # Obtain the regressed PT and Mass
        reg_j_pt = (
            j_flat["pt"]
            * (1 - j_flat["rawFactor"])
            * reg_j_factor
        )
        reg_j_mass = (
            j_flat["mass"]
            * (1 - j_flat["rawFactor"])
            * reg_j_factor
        )

        if regression_params is None:
            reg_mask = ak.ones_like(reg_j_pt, dtype=bool)
        else:   
            # If regression parameters are provided, we use them
            # to select the jets to apply the regression to
            cut_btagB=getattr(regression_params, 'cut_btagB', -1.)
            cut_btagCvL=getattr(regression_params, 'cut_btagCvL', -1.)
        
            # Select which jets to apply the regression to (cuts are provided via parameter yaml)
            reg_mask = (j_flat[btag_b] >= cut_btagB) | (j_flat[btag_cvl] >= cut_btagCvL)

        # Apply regression only to jets where the regression is not 0
        reg_mask = (reg_mask) & (j_flat[pt_raw_corr] != 0) & (j_flat[pt_raw_corr_neutrino] != 0)
        
        # WARNING: Keeping both regressed and not regressed jets
        # can lead to issues if the regression is applied on only
        # part of the jets because the JEC should be applied ONLY
        # to the jets that have the regression applied.
        # This is why we throw away the jets that do not have the regression applied
        new_j_pt = ak.unflatten(reg_j_pt, nj)
        new_j_mass = ak.unflatten(reg_j_mass, nj)

        # Update the raw factor to 0 for the jets where regression is applied
        # because the REGRESSED PT IS THE NEW PT RAW of the jet_regressed collection
        new_raw_factor_flat = ak.zeros_like(j_flat['rawFactor'])
        new_raw_factor = ak.unflatten(new_raw_factor_flat, nj)

        # Replace the PT and Mass variables in the original jets collection
        reg_mask_unflatten = ak.unflatten(reg_mask, nj)
        jets_regressed = copy.copy(jets)
        jets_regressed = ak.with_field(jets_regressed, new_j_pt, 'pt')
        jets_regressed = ak.with_field(jets_regressed, new_j_mass, 'mass')
        jets_regressed = ak.with_field(jets_regressed, new_raw_factor, 'rawFactor')

        return jets_regressed, reg_mask_unflatten

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        # The values have been already calculated in the initialize method
        # We just need to apply the corrections to the events
        out = {}
        for jet_coll_name, jets in self.jets_calibrated.items():
            if jet_coll_name==None:
                continue
            
            # Creating a soft copy of the jets to avoid modifying the original one
            # stored in the calibrator when replacing the pt correctly.
            # In practice this is not using more memory, it is just making sure that changes of
            # pointers in the out dict do not affect the calibrator internal state.
            # N.B: we don't just replace the pt and mass in the jets from events
            # because we want to use the collection initialized in the calibrator.
            out[jet_coll_name] = copy.copy(jets)
            
        # Adapt pt and mass to the requested variation, if it is handled by this
        # calibrator. For the nominal and for variations owned by other calibrators the
        # nominal values are kept unchanged.
        if variation != "nominal" and variation in self._variations:
            # get the jet type from the variation name
            variation_parts = variation.split("_")
            jet_type = variation_parts[0]

            # get the variation type from the variation name
            if variation.endswith("Up"):
                variation_type = "_".join(variation_parts[1:])[:-2]  # remove 'Up'
                direction = "up"
            elif variation.endswith("Down"):
                variation_type = "_".join(variation_parts[1:])[:-4]  # remove 'Down'
                direction = "down"
            else:
                raise ValueError(f"JET Variation {variation} is not recognized. It should end with 'Up' or 'Down'.")

            # Check if the jet type is merged for variations
            if (
                "merge_collections_for_variations" in self.jet_calib_param
                and self.year in self.jet_calib_param.merge_collections_for_variations
                and jet_type in self.jet_calib_param.merge_collections_for_variations[self.year]
            ):
                for jet_type_to_merge in self.jet_calib_param.merge_collections_for_variations[self.year][jet_type]:
                    # print(f"Variation for merged collection {jet_type}/{jet_type_to_merge}")
                    self.apply_variation(out, jet_type_to_merge, variation_type, direction)
            else:
                # print(f"Variation for not-merged collection {jet_type}")
                self.apply_variation(out, jet_type, variation_type, direction)

        # Re-sort every calibrated jet collection by the (possibly varied) corrected pt.
        # This is done for the nominal AND for the variations so that the leading-jet
        # definition is consistent across them. The applied permutation is recorded as a
        # field on the collection (JET_SORTIDX_FIELD), so consumers of per-jet indices
        # (e.g. lepton.jetIdx) can undo the re-sorting via jets_in_original_order.
        for jet_coll_name in out:
            jet_type_alias = self.jetcoll_to_alias.get(jet_coll_name)
            if jet_type_alias is None:
                continue
            if self.jet_calib_param.sort_by_pt[self._year][jet_type_alias]:
                sorted_indices = ak.argsort(out[jet_coll_name]["pt"], axis=1, ascending=False)
                out[jet_coll_name] = out[jet_coll_name][sorted_indices]
                out[jet_coll_name] = ak.with_field(out[jet_coll_name], sorted_indices, JET_SORTIDX_FIELD)

        return out

    def apply_variation(self, out, jet_type, variation_type, direction):
        if jet_type not in self.jet_calib_param.collection[self.year]:
            raise ValueError(f"Jet type {jet_type} not found in the parameters for year {self.year}.")

        # get the jet collection name from the parameters
        jet_coll_name = self.jet_calib_param.collection[self.year][jet_type]
        #print(f"\t Applying variation for {jet_type}/{jet_coll_name}, {variation_type}, {direction}")
        if jet_coll_name==None:
            return
        if jet_coll_name not in self.jets_calibrated:
            raise ValueError(f"Jet collection {jet_coll_name} not found in the calibrated jets.")
        # Apply the variation to the jets. Re-sorting is handled uniformly by calibrate.
        if direction == "up":
            out[jet_coll_name]["pt"] = self.jets_calibrated[jet_coll_name][f"pt_{variation_type}_up"]
            out[jet_coll_name]["mass"] = self.jets_calibrated[jet_coll_name][f"mass_{variation_type}_up"]
        elif direction == "down":
            out[jet_coll_name]["pt"] = self.jets_calibrated[jet_coll_name][f"pt_{variation_type}_down"]
            out[jet_coll_name]["mass"] = self.jets_calibrated[jet_coll_name][f"mass_{variation_type}_down"]

        # Factor bookkeeping must follow the selected variation as well as pt.
        # MET can then remove JER independently without removing a JES shift.
        # Every variation named JER* (e.g. an analysis split of JER in |eta|) is a JER shift.
        nominal = self.jets_calibrated[jet_coll_name]
        ratio = ak.where(nominal.pt != 0, out[jet_coll_name].pt / nominal.pt, 1.)
        factor = "jer_factor" if variation_type.upper().startswith("JER") else "jec_factor"
        if factor in nominal.fields:
            out[jet_coll_name][factor] = nominal[factor] * ratio

        # Keep the rawFactor consistent with the varied pt. The raw pt is invariant, so
        # rawFactor = 1 - pt_raw/pt, exactly as initialize() computes it for the nominal.
        # Without this the varied jets keep the *nominal* rawFactor, and any consumer that
        # derives the JEC factor or the raw pt from rawFactor -- notably the type-1 MET
        # recompute -- would be wrong for the variation. This is element-wise, so the
        # subsequent uniform re-sort in calibrate() carries the updated rawFactor along.
        out[jet_coll_name]["rawFactor"] = ak.where(
            out[jet_coll_name]["pt"] != 0,
            1 - out[jet_coll_name]["pt_raw"] / out[jet_coll_name]["pt"],
            0,
        )

class JetsSoftdropMassCalibrator(Calibrator):
    """
    This calibator applies the JEC to the softdrop mass of AK8 jets.
    The set of calibrations to be applied is defined in the parameters file under the 
    `jets_calibration.collection` section.
    All the jet types that have apply_jec_MC or apply_jec_Data set to True will be calibrated.
    If the pT regression is requested for a jet type, it should be done by the JetsPtRegressionCalibrator, 
    this calibrator will raise an exception if configured to apply pT regression.
    """
    
    name = "msoftdrop_calibration"
    has_variations = True
    isMC_only = False

    def __init__(self, params, metadata, do_variations, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)
        self._year = metadata["year"]
        self.jet_calib_param = self.params.jets_calibration
        self.jets_calibrated = {}
        self.jets_calibrated_types = []
        # It is filled dynamically in the initialize method
        self.calibrated_collections = []

    def initialize(self, events):
        nano_aod_version = get_nano_version(events,self.params,self._year)
        # Load the calibration of each jet type requested by the parameters
        for jet_type, jet_coll_name in self.jet_calib_param.collection[self.year].items():
            # Calibrate only AK8 jets
            if jet_type in ["AK8PFPuppi"]:
                # Define the subjet type for the correction of subjets
                if self.year.lower() in ["2016_prevfp", "2016_postvfp", "2017", "2018"]:
                    subjet_type = "AK4PFchs"
                else:
                    subjet_type = "AK4PFPuppi"
            else:
                print("WARNING: JetsSoftdropMassCalibrator only supports AK8PFPuppi jets for softdrop mass calibration." +
                      f" Jet type {jet_type} will be skipped.")
                continue


            # Check if the collection is enables in the parameters
            if self.isMC:
                if (self.jet_calib_param.apply_jec_msoftdrop_MC[self.year][jet_type] == False):
                    # If the collection is not enabled, we skip it
                    continue
            else:
                if self.jet_calib_param.apply_jec_msoftdrop_Data[self.year][jet_type] == False:
                    # If the collection is not enabled, we skip it
                    continue

            # register the collection as calibrated by this calibrator
            self.calibrated_collections.append(jet_coll_name)

            # N.B.: since the correction is applied to the subjets of the AK8 jet, the parameters for AK4 jets are passed
            self.jets_calibrated[jet_coll_name] = msoftdrop_correction(
                calib_params=self.jet_calib_param.jet_types[subjet_type][self._year],
                variations=self.jet_calib_param.variations[subjet_type][self._year],
                events=events,
                subjet_type = subjet_type,   # AK4PFPuppi (approximation: the subjets are corrected with AK4 jet corrections)
                jet_coll_name=jet_coll_name, # AK8PFPuppi
                chunk_metadata={
                    "year": self._year,
                    "isMC": self.metadata["isMC"],
                    "era": self.metadata["era"] if "era" in self.metadata else None,
                    "nano_version": get_nano_version(events, self.params, self._year),
                },
                nano_version=nano_aod_version,
                jec_syst=self.do_variations
            )
            # Add to the list of the types calibrated
            self.jets_calibrated_types.append(jet_type)

        assert len(self.jets_calibrated_types) > 0, "No jet types were calibrated in JetsSoftdropMassCalibrator. Please check the configuration."

        # Prepare the list of available variations
        # For this we just read from the parameters
        available_jet_variations = []

        # N.B.: JES variations are not yet implemented for msoftdrop
        #for jet_type in self.jet_calib_param.collection[self.year].keys():
        #    if jet_type in ["AK8PFPuppi"]:
        #        # Define the subjet type for the correction of subjets
        #        if self.year.lower() in ["2016_prevfp", "2016_postvfp", "2017", "2018"]:
        #            subjet_type = "AK4PFchs"
        #        else:
        #            subjet_type = "AK4PFPuppi"
        #    else:
        #        continue
        #    if subjet_type not in self.jets_calibrated_types:
        #        # If the jet type is not calibrated, we skip it
        #        continue
        #    if subjet_type in self.jet_calib_param.variations:
        #        if self.year not in self.jet_calib_param.variations[jet_type]:
        #            continue
        #        # If the jet type has variations, we add them to the list
        #        # of variations available for this calibrator
        #        for variation in self.jet_calib_param.variations[jet_type][self.year]:
        #            if "JER" in variation:
        #                # Softdrop mass variations do not include JER variations
        #                continue
        #            available_jet_variations +=[
        #                f"{subjet_type}_{variation}Up",
        #                f"{subjet_type}_{variation}Down"
        #            ]
        #            # we want to vary independently each jet type
        self._variations = list(sorted(set(available_jet_variations)))  # remove duplicates


    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        # The values have been already calculated in the initialize method
        # We just need to apply the corrections to the events
        out = {}
        for jet_coll_name, jets in self.jets_calibrated.items():
            if not jet_coll_name == "FatJet":
                continue
            # Creating a soft copy of the jets to avoid modifying the original one 
            # stored in the calibrator when replaing the pt correctly
            # N.B: we don't just replace the pt and mass in the jets from events
            # because we want to use the collection initialized in the calibrator. 
            out[jet_coll_name] = copy.copy(jets)

        if variation == "nominal" or variation not in self._variations:
            # For nominal and unrelated variation return the nominal
            # If the variation is nominal or not in the list of variations, we return the nominal values
            return out
        
        # Otherwise, adapt pt and mass according to calibrations:
        # get the jet type from the variation name
        variation_parts = variation.split("_")
        jet_type = variation_parts[0]
        if jet_type not in self.jet_calib_param.collection[self.year]:
            raise ValueError(f"Jet type {jet_type} not found in the parameters for year {self.year}.")
        # get the variation type from the variation name
        if variation.endswith("Up"):
            variation_type = "_".join(variation_parts[1:])[:-2]  # remove 'Up'
            direction = "up"
        elif variation.endswith("Down"):
            variation_type = "_".join(variation_parts[1:])[:-4]  # remove 'Down'
            direction = "down"
        else:
            raise ValueError(f"JET Variation {variation} is not recognized. It should end with 'Up' or 'Down'.")
        
        # get the jet collection name from the parameters
        jet_coll_name = self.jet_calib_param.collection[self.year][jet_type]
        if jet_coll_name not in self.jets_calibrated:
            raise ValueError(f"Jet collection {jet_coll_name} not found in the calibrated jets.")
        # Apply the variation to the jets
        if direction == "up":
            out[jet_coll_name]["msoftdrop"] = self.jets_calibrated[jet_coll_name][f"msoftdrop_{variation_type}_up"]
        elif direction == "down":
            out[jet_coll_name]["msoftdrop"] = self.jets_calibrated[jet_coll_name][f"msoftdrop_{variation_type}_down"]
   
        return out


###########################################
class HEM2018Calibrator(Calibrator):
    """One-sided 2018 HEM15/16 jet-response variation for MC.

    HEM2018Down scales pt and mass of the tight-ID jets with pt > 15 GeV in the HEM region
    (0.80 for -2.5 < eta < -1.3, 0.65 for -3.0 < eta < -2.5, -1.57 < phi < -0.87);
    HEM2018Up is the nominal. It acts on the AK4 CHS and Puppi jet collections of
    `jets_calibration.collection[year]` and re-sorts them by pt following
    `jets_calibration.sort_by_pt`. Run it after the JetsCalibrator and before the
    METCalibrator, so that the shift propagates to the type-1 MET via rawFactor.
    """

    name = "HEM2018"
    has_variations = True
    isMC_only = True
    years = ["2018", "2018_v15"]
    jet_types = ["AK4PFchs", "AK4PFPuppi"]

    def __init__(self, params, metadata, do_variations, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)
        # instance attributes: the CalibratorsManager reads them after the constructor
        self.calibrated_collections = []
        self.sort_by_pt = {}
        if self.isMC and self.year in self.years:
            jet_calib = self.params.jets_calibration
            aliases = jet_calib.get("collection_name_alias", {}).get(self.year, {})
            # select by jet type, not by alias: CorrT1METJet types alias to AK4PFchs/AK4PFPuppi
            for jet_type, jet_coll_name in jet_calib.collection[self.year].items():
                if jet_type not in self.jet_types or jet_coll_name is None:
                    continue
                alias = aliases.get(jet_type, jet_type)
                self.calibrated_collections.append(jet_coll_name)
                self.sort_by_pt[jet_coll_name] = jet_calib.sort_by_pt[self.year][alias]

        if self.do_variations and self.calibrated_collections:
            self._variations = ["HEM2018Up", "HEM2018Down"]
        else:
            self._variations = []

    def initialize(self, events):
        pass

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        # Only HEM2018Down changes the jets: for every other variation keep the collections
        # as produced by the previous calibrators.
        if variation != "HEM2018Down":
            return {}

        out = {}
        for jet_coll_name in self.calibrated_collections:
            jets = copy.copy(events[jet_coll_name])
            # tight ID as in the jet preselection (NanoAODv15 has no jetId branch)
            jet_id = compute_jetId(events, jet_coll_name, self.params, self.year)
            common_mask = (
                (jets.pt > 15.0)
                & ((jet_id & 2) > 0)
                & (jets.phi > -1.57)
                & (jets.phi < -0.87)
            )
            hem_20 = common_mask & (jets.eta > -2.5) & (jets.eta < -1.3)
            hem_35 = common_mask & (jets.eta > -3.0) & (jets.eta < -2.5)
            scale = ak.where(hem_20, 0.80, ak.where(hem_35, 0.65, 1.0))

            shifted_pt = jets.pt * scale
            # keep the raw pt invariant: pt_raw = pt*(1-rawFactor) = shifted_pt*(1-new rawFactor)
            shifted_raw_factor = ak.where(
                shifted_pt != 0, 1.0 - (1.0 - jets.rawFactor) * jets.pt / shifted_pt, 0.0
            )
            jets = ak.with_field(jets, shifted_pt, "pt")
            jets = ak.with_field(jets, jets.mass * scale, "mass")
            jets = ak.with_field(jets, shifted_raw_factor, "rawFactor")

            if self.sort_by_pt[jet_coll_name]:
                # compose with the permutation of the previous calibrators so that
                # jets_in_original_order still restores the NanoAOD order
                if JET_SORTIDX_FIELD in jets.fields:
                    previous_sortidx = jets[JET_SORTIDX_FIELD]
                else:
                    previous_sortidx = ak.local_index(jets.pt, axis=1)
                new_sortidx = ak.argsort(jets.pt, axis=1, ascending=False)
                jets = jets[new_sortidx]
                jets = ak.with_field(jets, previous_sortidx[new_sortidx], JET_SORTIDX_FIELD)

            out[jet_coll_name] = jets
        return out

###########################################
class METCalibrator(Calibrator):

    name = "met_type1_calibration"
    has_variations = True
    isMC_only = False
 
    def __init__(self, params, metadata, do_variations=True, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)
        jet_calib_param = self.params.jets_calibration
        met_calib_param = self.params.met_calibration
        self.met_calib_cfg = met_calib_param[self.year]
        if self.isMC:
            self.met_calib_active = self.met_calib_cfg.apply_MC
        else:
            self.met_calib_active = self.met_calib_cfg.apply_data
        self.met_branch = self.met_calib_cfg.MET_collection
        self.rawMet_branch = self.met_calib_cfg.RawMET_collection
        self.corrT1METJet_branch = self.met_calib_cfg.CorrT1METJet_collection
        self.calibrated_collections = [f"{self.met_branch}.pt", f"{self.met_branch}.phi"]
        self.jet_collection = self.met_calib_cfg.Jet_collection
        self._variations = ["unclust_EnUp", "unclust_EnDown"]
        # Optional Run-3 PUPPI controls; historical defaults are retained.
        self.max_abs_eta = self.met_calib_cfg.get("max_abs_eta", None)
        if self.max_abs_eta is not None:
            self.max_abs_eta = float(self.max_abs_eta)
            if not np.isfinite(self.max_abs_eta) or self.max_abs_eta <= 0:
                raise ValueError("MET max_abs_eta must be finite and positive")
        self.propagate_jer = self.met_calib_cfg.get("propagate_jer", True)
        self.store_components = self.met_calib_cfg.get("store_components", False)
        # Lepton-scale propagation is not part of the JME Type-1 recipe; it is an
        # analysis choice. Default True keeps the historical behaviour.
        self.propagate_leptons = bool(self.met_calib_cfg.get("propagate_leptons", True))
        self.component_fields = [f"delta_{kind}_{axis}" for kind in ("jet", "lowpt", "electron", "muon") for axis in ("px", "py")]
        if self.store_components:
            self.calibrated_collections += [f"{self.met_branch}.{field}" for field in self.component_fields]
       
    def initialize(self, events):
        pass

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        '''
        From `https://indico.cern.ch/event/1644923/contributions/6916115/attachments/3211593/5720863/260202_JMEGeneral_Type1METWithNano_Nurfikri.pdf'''
        #load raw Met
        met_final = vector.zip({"rho": events[self.rawMet_branch]["pt"], 
                                "phi": events[self.rawMet_branch]["phi"]})

        components = ({field: ak.zeros_like(events[self.rawMet_branch]["pt"])
                       for field in self.component_fields} if self.store_components else {})
        # Check if the MET calibration is active
        if self.met_calib_active:
            # print("Calibrating METs using jet collection:", self.jet_collection)
            jets_calib = events[self.jet_collection]
            # The JetsCalibrator keeps rawFactor consistent with the (possibly varied) pt
            # -- see JetsCalibrator.apply_variation -- so 1/(1-rawFactor) is the correct
            # L1L2L3 factor and pt*(1-rawFactor) is the invariant raw pt for both the
            # nominal and the JES/JER variations.
            jet_jecL1L2L3 = 1./(1. - jets_calib["rawFactor"])
            jet_jecL1 = 1. # For Puppi jets (Run3). NB: wrong for Run2 CHS jets, which carry
                           # an L1/PU offset -> deferred to the Run2 MET follow-up (A2).

            corrT1METJet = events[self.corrT1METJet_branch]
            corrT1METJet_jecL1L2L3 = 1./(1. - corrT1METJet["rawFactor"])
            # CorrT1METJet can be calibrated by JetsCalibrator when configured.
            # Its rawFactor must describe the selected calibrated/varied collection.
            if self.isMC and not self.propagate_jer:
                for jets in (jets_calib, corrT1METJet):
                    if "jer_factor" not in jets.fields:
                        raise ValueError("MET-only JER control requires JetsCalibrator jer_factor bookkeeping")
                    if ak.any((jets.jer_factor <= 0) | ~np.isfinite(jets.jer_factor)):
                        raise ValueError("Invalid jer_factor in Type-1 MET inputs")
                jet_jecL1L2L3 = jet_jecL1L2L3 / jets_calib.jer_factor
                corrT1METJet_jecL1L2L3 = corrT1METJet_jecL1L2L3 / corrT1METJet.jer_factor

            jet_pt_noMuRaw = jets_calib["pt"] * (1. - jets_calib["rawFactor"])*(1. - jets_calib["muonSubtrFactor"])
            if "muonSubtrDeltaPhi" in jets_calib.fields:
                jet_phi_noMuRaw = jets_calib["muonSubtrDeltaPhi"] + jets_calib["phi"]
            else:
                jet_phi_noMuRaw = jets_calib["phi"]
            corrT1METJet_pt_noMuRaw = corrT1METJet["rawPt"] * (1. - corrT1METJet["muonSubtrFactor"])
            if "muonSubtrDeltaPhi" in corrT1METJet.fields:
                corrT1METJet_phi_noMuRaw = corrT1METJet["muonSubtrDeltaPhi"] + corrT1METJet["phi"]
            else:
                corrT1METJet_phi_noMuRaw = corrT1METJet["phi"]  
            
            jet_pt_noMuL1 = jet_pt_noMuRaw  * jet_jecL1
            jet_pt_noMuL1L2L3 = jet_pt_noMuRaw * jet_jecL1L2L3 
            corrT1METJet_pt_noMuL1 = corrT1METJet_pt_noMuRaw * jet_jecL1
            corrT1METJet_pt_noMuL1L2L3 = corrT1METJet_pt_noMuRaw * corrT1METJet_jecL1L2L3
            
            mask_jets = (jet_pt_noMuL1L2L3>15) & \
                        (jets_calib["chEmEF"] + jets_calib["neEmEF"] < 0.9) 
            if "EmEF" in corrT1METJet.fields:
                mask_corrT1METJet = (corrT1METJet_pt_noMuL1L2L3 > 15) & \
                                    (corrT1METJet["EmEF"] < 0.9)
            else:
                mask_corrT1METJet = corrT1METJet_pt_noMuL1L2L3 > 15

            if self.max_abs_eta is not None:
                mask_jets = mask_jets & (abs(jets_calib.eta) < self.max_abs_eta)
                mask_corrT1METJet = mask_corrT1METJet & (abs(corrT1METJet.eta) < self.max_abs_eta)

            jet_p2D_noMuL1L2L3 = vector.zip({"rho": jet_pt_noMuL1L2L3[mask_jets], 
                                            "phi": jet_phi_noMuRaw[mask_jets]})
            jet_p2D_noMuL1 = vector.zip({"rho": jet_pt_noMuL1[mask_jets], 
                                        "phi": jet_phi_noMuRaw[mask_jets]})
            corrT1METJet_p2D_noMuL1L2L3 = vector.zip({"rho": corrT1METJet_pt_noMuL1L2L3[mask_corrT1METJet], 
                                                    "phi": corrT1METJet_phi_noMuRaw[mask_corrT1METJet]})
            corrT1METJet_p2D_noMuL1 = vector.zip({"rho": corrT1METJet_pt_noMuL1[mask_corrT1METJet], 
                                                "phi": corrT1METJet_phi_noMuRaw[mask_corrT1METJet]})
            # Deltas
            jet_p2D_corrTerMET = jet_p2D_noMuL1L2L3 - jet_p2D_noMuL1
            corrT1METJet_p2D_corrTerMET = corrT1METJet_p2D_noMuL1L2L3 - corrT1METJet_p2D_noMuL1

            # Summing vectors in Cartesian coordinates
            jet_p2D_corrTerMET_sum = vector.zip(
                {
                    "x": ak.sum(jet_p2D_corrTerMET.x, axis=1),
                    "y": ak.sum(jet_p2D_corrTerMET.y, axis=1),
                }
            )
            met_final = met_final - jet_p2D_corrTerMET_sum
            if self.store_components:
                components["delta_jet_px"] = jet_p2D_corrTerMET_sum.x
                components["delta_jet_py"] = jet_p2D_corrTerMET_sum.y

            # Do the same for the corrT1METJet part
            corrT1METJet_p2D_corrTerMET_sum = vector.zip(
                {
                    "x": ak.sum(corrT1METJet_p2D_corrTerMET.x, axis=1),
                    "y": ak.sum(corrT1METJet_p2D_corrTerMET.y, axis=1),
                }
            )
            met_final = met_final - corrT1METJet_p2D_corrTerMET_sum
            if self.store_components:
                components["delta_lowpt_px"] = corrT1METJet_p2D_corrTerMET_sum.x
                components["delta_lowpt_py"] = corrT1METJet_p2D_corrTerMET_sum.y

        # Now include electron and muon corrections if they are in the original columns
        # This means that they have been corrected.
        if self.propagate_leptons and "Electron.pt" in orig_colls:
            ele_p2D = vector.zip({"rho": orig_colls["Electron.pt"], 
                                  "phi": events["Electron"]["phi"]})
            ele_p2D_calib = vector.zip({"rho": events["Electron"]["pt"], 
                                        "phi": events["Electron"]["phi"]})
            ele_p2D_delta = ele_p2D_calib - ele_p2D
            ele_p2D_delta_sum = vector.zip(
                { "x": ak.sum(ele_p2D_delta.x, axis=1),
                    "y": ak.sum(ele_p2D_delta.y, axis=1),
                }
            )
            met_final = met_final - ele_p2D_delta_sum
            if self.store_components:
                components["delta_electron_px"] = ele_p2D_delta_sum.x
                components["delta_electron_py"] = ele_p2D_delta_sum.y
        
        if self.propagate_leptons and "Muon.pt" in orig_colls:
            mu_p2D = vector.zip({"rho": orig_colls["Muon.pt"], 
                                  "phi": events["Muon"]["phi"]})
            mu_p2D_calib = vector.zip({"rho": events["Muon"]["pt"], 
                                        "phi": events["Muon"]["phi"]})
            mu_p2D_delta = mu_p2D_calib - mu_p2D
            mu_p2D_delta_sum = vector.zip(
                { "x": ak.sum(mu_p2D_delta.x, axis=1),
                  "y": ak.sum(mu_p2D_delta.y, axis=1),
                }
            )
            met_final = met_final - mu_p2D_delta_sum
            if self.store_components:
                components["delta_muon_px"] = mu_p2D_delta_sum.x
                components["delta_muon_py"] = mu_p2D_delta_sum.y
        # Check for the unclustered energy variation 
        # It is taken from the PuppiMET collection and reapplied
        if variation in ["unclust_EnUp", "unclust_EnDown"]:
            if self.met_branch=="PuppiMET":
                direct = "Up" if variation=="unclust_EnUp" else "Down"
                delta_met = vector.zip({
                            "rho": events[self.met_branch]["ptUnclustered"+direct],
                            "phi": events[self.met_branch]["phiUnclustered"+direct]
                        }) - vector.zip({
                            "rho": events[self.met_branch]["pt"],
                            "phi": events[self.met_branch]["phi"]
                        })
                met_final = met_final + delta_met
            
            elif self.met_branch=="MET": 
                metx = events[self.met_branch]["pt"] * np.cos(events[self.met_branch]["phi"])
                mety = events[self.met_branch]["pt"] * np.sin(events[self.met_branch]["phi"])
                if variation=="unclust_EnUp":
                    metx = metx + events[self.met_branch]["MetUnclustEnUpDeltaX"]
                    mety = mety + events[self.met_branch]["MetUnclustEnUpDeltaY"]
                else:
                    metx = metx - events[self.met_branch]["MetUnclustEnUpDeltaX"]
                    mety = mety - events[self.met_branch]["MetUnclustEnUpDeltaY"]
                
                met_final = vector.zip({
                    "rho": np.hypot(metx, mety),
                    "phi": np.arctan2(mety, metx)
                }) 
            else:
                print(f"WARNING: Met branch {self.met_branch} not supported for unclustered Energy shifts")

                


        out = {f"{self.met_branch}.pt": met_final.rho,
               f"{self.met_branch}.phi": met_final.phi}
        if self.store_components:
            out.update({f"{self.met_branch}.{field}": value for field, value in components.items()})
        return out



##############################################
class ElectronsScaleCalibrator(Calibrator):

    name = "electron_scale_and_smearing"
    has_variations = True
    isMC_only = False
    calibrated_collections = ["Electron.pt", "Electron.pt_original", "Electron.energyErr"]

    def __init__(self, params, metadata, do_variations=True, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)
        self.ss_params = self.params.lepton_scale_factors.electron_sf.scale_and_smearing
        if not self.ss_params.apply[self.year]:
            # If the scale and smearing is not applied, we do not need to initialize the calibrator
            self.ssfile = None
            self._variations = []
            self.calibrated_collections = []
            self.enabled = False
            return
        self.enabled = True
        self.ssfile = self.ss_params.correctionlib_config[self.year]["file"]
        self.correction_name = self.ss_params.correctionlib_config[self.year]["correction_name"]
        self.et_dependent = self.ss_params.correctionlib_config[self.year].get("et_dependent", False)
        if self.isMC:
            self._variations = ["ele_scaleUp", "ele_scaleDown", "ele_smearUp", "ele_smearDown"]
        else:
            self._variations = []
        

    def initialize(self, events):
        # initialize the calibrator
        if not self.enabled:
            return
        self.electrons = ak.with_field(events.Electron,
                                       events["Electron"]["deltaEtaSC"] + events["Electron"]["eta"],
                                       "etaSC")
        self.electrons = ak.with_field(self.electrons, self.electrons["pt"], "pt_original")
        if self.isMC:
            # If the events are MC, we apply smearing
            if self.et_dependent:
                self.smeared_pt = get_ele_smeared_etdependent(self.electrons, self.ssfile, 
                                                             self.correction_name.smear, 
                                                             isMC=True, only_nominal=False,
                                                             event=events["event"],
                                                             luminosity_block=events["luminosityBlock"])
                self.scaled_pt = get_ele_scaled_etdependent(self.electrons, self.ssfile, 
                                                           self.correction_name.scale, self.correction_name.smear,
                                                           isMC=True, runNr=events["run"], year=self.year)
            else:
                self.smeared_pt = get_ele_smeared(self.electrons, self.ssfile, self.correction_name.smear,
                                                isMC=True, only_nominal=False,
                                                event=events["event"],
                                                luminosity_block=events["luminosityBlock"])
                # Also get the scale variations, without scaling the nominal
                self.scaled_pt = get_ele_scaled(self.electrons, self.ssfile, self.correction_name.scale,
                                                isMC=True, runNr=events["run"])
          
        else:
            # If the events are data, we apply only scaling
            if self.et_dependent:
                self.scaled_pt = get_ele_scaled_etdependent(self.electrons, self.ssfile, 
                                                           self.correction_name.scale, self.correction_name.smear,
                                                           isMC=False, runNr=events["run"], year=self.year)
            else:
                self.scaled_pt = get_ele_scaled(self.electrons, self.ssfile, self.correction_name.scale,
                                            isMC=False, runNr=events["run"])


    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        if not self.enabled:
            return {}
        if self.et_dependent:
            if self.isMC:
                if variation == "nominal" or variation not in self._variations:
                    # If the variation is nominal or not handled by this calibrator
                    # we return the original pt
                    return {"Electron.pt": self.smeared_pt["pt"]["nominal"],
                            "Electron.pt_original": self.electrons["pt_original"],
                            "Electron.energyErr": self.smeared_pt["energyErr"]["nominal"]}
                elif variation == "ele_scaleUp":
                    return {"Electron.pt": self.scaled_pt["pt"]["up"],
                            "Electron.pt_original": self.electrons["pt_original"],
                            "Electron.energyErr": self.scaled_pt["energyErr"]["up"]}
                elif variation == "ele_scaleDown":
                    return {"Electron.pt": self.scaled_pt["pt"]["down"],
                            "Electron.pt_original": self.electrons["pt_original"],
                            "Electron.energyErr": self.scaled_pt["energyErr"]["down"]}
                elif variation == "ele_smearUp":
                    return {"Electron.pt": self.smeared_pt["pt"]["up"],
                            "Electron.pt_original": self.electrons["pt_original"],
                            "Electron.energyErr": self.smeared_pt["energyErr"]["up"]}
                elif variation == "ele_smearDown":
                    return {"Electron.pt": self.smeared_pt["pt"]["down"],
                            "Electron.pt_original": self.electrons["pt_original"],
                            "Electron.energyErr": self.smeared_pt["energyErr"]["down"]}
            else:
                # If the events are data, we do not apply smearing
                return {"Electron.pt": self.scaled_pt["pt"]["nominal"],
                        "Electron.pt_original": self.electrons["pt_original"],
                        "Electron.energyErr": self.scaled_pt["energyErr"]["nominal"]}
        else:  # older, non pt dependent corrections, energyErr not available
            if self.isMC:
                if variation == "nominal" or variation not in self._variations:
                    # If the variation is nominal or not handled by this calibrator
                    # we return the original pt
                    return {"Electron.pt": self.smeared_pt["pt"]["nominal"],
                            "Electron.pt_original": self.electrons["pt_original"]}
                elif variation == "ele_scaleUp":
                    return {"Electron.pt": self.scaled_pt["pt"]["up"],
                            "Electron.pt_original": self.electrons["pt_original"]}
                elif variation == "ele_scaleDown":
                    return {"Electron.pt": self.scaled_pt["pt"]["down"],
                            "Electron.pt_original": self.electrons["pt_original"]}
                elif variation == "ele_smearUp":
                    return {"Electron.pt": self.smeared_pt["pt"]["up"],
                            "Electron.pt_original": self.electrons["pt_original"]}
                elif variation == "ele_smearDown":
                    return {"Electron.pt": self.smeared_pt["pt"]["down"],
                            "Electron.pt_original": self.electrons["pt_original"]}
            else:
                # If the events are data, we do not apply smearing
                return {"Electron.pt": self.scaled_pt["pt"]["nominal"],
                        "Electron.pt_original": self.electrons["pt_original"]}

class MuonsCalibrator(Calibrator):

    name = "muons_scale_and_resolution"
    has_variations = True
    isMC_only = False
    calibrated_collections = ["Muon.pt", "Muon.pt_original", "Muon.energyErr"]


    def __init__(self, params, metadata, do_variations=True, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)

        self._year = metadata["year"]
        self.isMC = metadata["isMC"]
        self.mscare_params = self.params.lepton_scale_factors.muon_sf.scale_and_resolution

        if not self.mscare_params.apply[self._year]:
            self.enabled = False
            self._variations = []
            self.calibrated_collections = []
            return

        self.enabled = True
        self.cset = load_correction_set(
            self.mscare_params.correctionlib_config[self._year]["file"]
        )

        # Define variations
        if self.isMC:
            self._variations = [
                "muon_scaleUp",
                "muon_scaleDown",
                "muon_smearUp",
                "muon_smearDown",
            ]
        else:
            self._variations = []
        
        # Storage for all nominal + variations
        self.cache = {}

    def initialize(self, events):
        if not self.enabled:
            return

        mu = events.Muon
        
        self.muons = ak.with_field(mu, mu.pt, "pt_original")
        self.muons = ak.with_field(self.muons, ak.zeros_like(mu.pt), "energyErr")  

        # Save raw pt
        pt_raw = mu.pt
        self.cache["pt_raw"] = pt_raw

        flag = 0 if self.isMC else 1

        # Nominal scale → pt_scaled
        pt_scaled = pt_scale(
            flag, mu.pt, mu.eta, mu.phi, mu.charge,
            self.cset, nested=True
        )

        # Smearing or not
        if self.isMC:
            pt_corr = pt_resol(
                pt_scaled, mu.eta, mu.phi, mu.nTrackerLayers,
                events.event, events.luminosityBlock,
                self.cset, nested=True,
                # RNG is a reproducible correctionlib "RandomSmearing" (hashprng) node
                # keyed on (event, lumi, phi), evaluated inside get_rndm.
            )
        else:
            pt_corr = pt_scaled
            
        self.pt_corr = pt_corr

        if self.isMC:
            smear_up  = pt_resol_var(pt_scaled, pt_corr, mu.eta, "up", self.cset, nested=True)
            smear_down = pt_resol_var(pt_scaled, pt_corr, mu.eta, "dn", self.cset, nested=True)
        else:
            smear_up = smear_down = pt_scaled

        # like Electron: smeared_pt["pt"]["nominal"] etc.
        self.smeared_pt = {
            "pt": {
                "nominal": pt_corr,
                "up": smear_up,
                "down": smear_down,
            },
            "energyErr": {
                "nominal": ak.zeros_like(pt_raw),
                "up": ak.zeros_like(pt_raw),
                "down": ak.zeros_like(pt_raw),
            }
        }

        if self.isMC:
            scale_up = pt_scale_var(pt_corr, mu.eta, mu.phi, mu.charge, "up", self.cset, nested=True)
            scale_down = pt_scale_var(pt_corr, mu.eta, mu.phi, mu.charge, "dn", self.cset, nested=True)
        else:
            scale_up = scale_down = pt_scaled

        self.scaled_pt = {
            "pt": {
                "nominal": pt_scaled,
                "up": scale_up,
                "down": scale_down,
            },
            "energyErr": {
                "nominal": ak.zeros_like(pt_raw),
                "up": ak.zeros_like(pt_raw),
                "down": ak.zeros_like(pt_raw),
            }
        }
       

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):

        if not self.enabled:
            return {}


        # ---- NOMINAL ----
        if variation == "nominal" or variation not in self._variations:
            return {
                "Muon.pt": self.smeared_pt["pt"]["nominal"],
                "Muon.pt_original": self.muons["pt_original"],
                "Muon.energyErr": self.smeared_pt["energyErr"]["nominal"],
            }

        # ---- SCALE UP ----
        if variation == "muon_scaleUp":
            return {
                "Muon.pt": self.scaled_pt["pt"]["up"],
                "Muon.pt_original": self.muons["pt_original"],
                "Muon.energyErr": self.scaled_pt["energyErr"]["up"],
            }

        # ---- SCALE DOWN ----
        if variation == "muon_scaleDown":
            return {
                "Muon.pt": self.scaled_pt["pt"]["down"],
                "Muon.pt_original": self.muons["pt_original"],
                "Muon.energyErr": self.scaled_pt["energyErr"]["down"],
            }

        # ---- SMEAR UP ----
        if variation == "muon_smearUp":
            return {
                "Muon.pt": self.smeared_pt["pt"]["up"],
                "Muon.pt_original": self.muons["pt_original"],
                "Muon.energyErr": self.smeared_pt["energyErr"]["up"],
            }

        # ---- SMEAR DOWN ----
        if variation == "muon_smearDown":
            return {
                "Muon.pt": self.smeared_pt["pt"]["down"],
                "Muon.pt_original": self.muons["pt_original"],
                "Muon.energyErr": self.smeared_pt["energyErr"]["down"],
            }


#########################################
default_calibrators_sequence = [
    JetsCalibrator,
    HEM2018Calibrator,
    ElectronsScaleCalibrator,
    MuonsCalibrator,
    METCalibrator,
]
