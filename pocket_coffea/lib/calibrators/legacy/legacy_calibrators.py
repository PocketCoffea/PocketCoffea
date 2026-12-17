from ..calibrator import Calibrator
import numpy as np
import awkward as ak
import cachetools
import copy
from pocket_coffea.lib.calibrators.legacy.legacy_jet_correction import jet_correction
from pocket_coffea.lib.calibrators.legacy.roccor_wrapper import RoccoR as RoccoRWrapper
from pocket_coffea.utils.utils import get_nano_version
from pocket_coffea.lib.object_random import object_uniform

class JetsCalibrator(Calibrator):
    """
    This calibator applies the JEC to the jets and their uncertainties. 
    The set of calibrations to be applied is defined in the parameters file under the 
    `jets_calibration.collection` section.
    All the jet types that have apply_jec_MC or apply_jec_Data set to True will be calibrated.
    If the pT regression is requested for a jet type, it should be done by the JetsPtRegressionCalibrator, 
    this calibrator will raise an exception if configured to apply pT regression.
    """
    
    name = "jet_calibration_legacy"
    has_variations = True
    isMC_only = False

    def __init__(self, params, metadata, do_variations, jme_factory, **kwargs):
        super().__init__(params, metadata, do_variations=True, **kwargs)
        self.jme_factory = jme_factory
        self._year = metadata["year"]
        self.jet_calib_param = self.params.jets_calibration
        self.caches = [] 
        self.jets_calibrated = {}
        self.jets_calibrated_types = []
        # It is filled dynamically in the initialize method
        self.calibrated_collections = []

    def initialize(self, events):
        # Load the calibration of each jet type requested by the parameters
        for jet_type, jet_coll_name in self.jet_calib_param.collection[self.year].items():
            # Check if the collection is enables in the parameters
            if self.isMC:
                if (self.jet_calib_param.apply_jec_MC[self.year][jet_type] == False):
                    # If the collection is not enabled, we skip it
                    continue
            else:
                if self.jet_calib_param.apply_jec_Data[self.year][jet_type] == False:
                    # If the collection is not enabled, we skip it
                    continue

            if jet_coll_name in self.jets_calibrated:
                # If the collection is already calibrated with another jet_type, raise an error for misconfiguration
                raise ValueError(f"Jet collection {jet_coll_name} is already calibrated with another jet type. " +
                                 f"Current jet type: {jet_type}. Previous jet types: {self.jets_calibrated[jet_coll_name]}")

            # Check the Pt regression is not requested for this jet type 
            # and in that case send a warning and skim them
            if self.isMC and self.jet_calib_param.apply_pt_regr_MC[self.year][jet_type]:
                print(f"WARNING: Jet type {jet_type} is requested to be calibrated with pT regression: " +
                                    "skipped by JetCalibrator. Please activate the JetsPtRegressionCalibrator.")
                continue
            if not self.isMC and self.jet_calib_param.apply_pt_regr_Data[self.year][jet_type]:
                print(f"WARNING: Jet type {jet_type} is requested to be calibrated with pT regression: " +
                                    "skipped by JetCalibrator. Please activate the JetsPtRegressionCalibrator.")
                continue

            # register the collection as calibrated by this calibrator
            self.calibrated_collections.append(jet_coll_name)

            cache = cachetools.Cache(np.inf)
            self.caches.append(cache)
            self.jets_calibrated[jet_coll_name] = jet_correction(
                params=self.params,
                events=events,
                jets=events[jet_coll_name],
                factory=self.jme_factory,
                jet_type = jet_type,
                chunk_metadata={
                    "year": self.metadata["year"],
                    "isMC": self.metadata["isMC"],
                    "era": self.metadata["era"] if "era" in self.metadata else None,
                    "nano_version": get_nano_version(events, self.params, self.metadata["year"]),
                },
                cache=cache
            )

            # Add to the list of the types calibrated
            self.jets_calibrated_types.append(jet_type)

        # Prepare the list of available variations
        # For this we just read from the parameters
        available_jet_variations = []
        for jet_type in self.jet_calib_param.collection[self.year].keys():
            if jet_type not in self.jets_calibrated_types:
                # If the jet type is not calibrated, we skip it
                continue
            if jet_type in self.jet_calib_param.variations[self.year]:
                # If the jet type has variations, we add them to the list
                # of variations available for this calibrator
                for variation in self.jet_calib_param.variations[self.year][jet_type]:
                    available_jet_variations +=[
                        f"{jet_type}_{variation}Up",
                        f"{jet_type}_{variation}Down"
                    ]
                    # we want to vary independently each jet type
        self._variations = list(sorted(set(available_jet_variations)))  # remove duplicates


    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        # The values have been already calculated in the initialize method
        # We just need to apply the corrections to the events
        out = {}
        if variation == "nominal" or variation not in self._variations:
            # If the variation is nominal or not in the list of variations, we return the nominal values
            for jet_coll_name, jets in self.jets_calibrated.items():
                out[jet_coll_name] = jets
        else:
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
                out[jet_coll_name] = self.jets_calibrated[jet_coll_name][variation_type].up
            elif direction == "down":
                out[jet_coll_name] = self.jets_calibrated[jet_coll_name][variation_type].down
            
        return out

class JetsPtRegressionCalibrator(JetsCalibrator):
    """
    This calibrator applied the Pt regression from PNet and UParT to the jets, before
    applying dedicated JEC calibrators.

    It is a subclass of JetsCalibrator, so it can be used in the same way.
    The jet_calibation.yaml parameters configures the regression and JEC to be applied. 
    Dedicated jet_types are used to distinguish between the different regression algorithms.

    All the jets type with "Regression" in their name will be calibrated by this calibrator, the 
    others will be ignored (and should be calibrated by the JetsCalibrator).

    The do_variations flag is passed to the base class, but it is not used in this calibrator,
    as the variations are always computed by the coffea JEC evaluator.
    """
    name = "jet_calibration_with_pt_regression_legacy"
    has_variations = True
    isMC_only = False

    def __init__(self, params, metadata, do_variations, jme_factory, **kwargs):
        super().__init__(params, metadata, do_variations, jme_factory, **kwargs)
        # It is filled dynamically in the initialize method depending on the parameters
        self.calibrated_collections = []
  
    def initialize(self, events):
        # Load the calibration of each jet type requested by the parameters
        for jet_type, jet_coll_name in self.jet_calib_param.collection[self.year].items():
            
            # check if the jet regression is requested, if not skip it
            if self.isMC:
                if not self.jet_calib_param.apply_pt_regr_MC[self.year][jet_type]:
                    # If the collection is not enabled, we skip it
                    continue    
            else:
                if not self.jet_calib_param.apply_pt_regr_Data[self.year][jet_type]:
                    # If the collection is not enabled, we skip it
                    continue

            if jet_coll_name in self.jets_calibrated:
                # If the collection is already calibrated with another jet_type, raise an error for misconfiguration
                raise ValueError(f"Jet collection {jet_coll_name} is already calibrated with another jet type. " +
                                 f"Current jet type: {jet_type}. Previous jet types: {self.jets_calibrated[jet_coll_name]}")
            # Check if the JEC application is requested for this jet type: it should! 
            # in case it is not raise an error as this jets should ne calibated after the regression
            # Check if the collection is enables in the parameters
            if self.isMC and self.jet_calib_param.apply_jec_MC[self.year][jet_type] == False:
                raise ValueError(f"Jet type {jet_type} is requested to be calibrated with Pt regression" + 
                                  " but the JEC application is not configured. Please check the parameters." +
                                   " In case you only want to apply the JEC and not the regression, use JetsCalibrator instead.")
            if not self.isMC and self.jet_calib_param.apply_jec_Data[self.year][jet_type] == False:
                raise ValueError(f"Jet type {jet_type} is requested to be calibrated with Pt regression" + 
                                  " but the JEC application is not configured. Please check the parameters." +
                                   " In case you only want to apply the JEC and not the regression, use JetsCalibrator instead.")

            self.calibrated_collections.append(jet_coll_name)

            regression_params = None
            # Get the regression parameters by collection
            if hasattr(self.params, 'object_preselection') and hasattr(self.params.object_preselection, jet_coll_name):
                jet_params = self.params.object_preselection[jet_coll_name]
                if hasattr(jet_params, 'regression'):
                    regression_params = jet_params.regression

            # Apply the regression to the jets before the JEC
            jets_regressed, reg_mask = self.apply_regression(events[jet_coll_name], jet_type, regression_params)

            cache = cachetools.Cache(np.inf)
            self.caches.append(cache)
            calibrated_jet = jet_correction(
                params=self.params,
                events=events,
                jets=jets_regressed,  # passing the regressed jets
                factory=self.jme_factory,
                jet_type=jet_type,
                chunk_metadata={
                    "year": self.metadata["year"],
                    "isMC": self.metadata["isMC"],
                    "era": self.metadata["era"] if "era" in self.metadata else None,
                    "nano_version": get_nano_version(events, self.params, self.metadata["year"]),
                },
                cache=cache
            )
            self.jets_calibrated[jet_coll_name]=calibrated_jet
            
            # Add to the list of the types calibrated
            self.jets_calibrated_types.append(jet_type)

        # Prepare the list of available variations
        # For this we just read from the parameters
        available_jet_variations = []
        for jet_type in self.jet_calib_param.collection[self.year].keys():
            if jet_type not in self.jets_calibrated_types:
                # If the jet type is not calibrated, we skip it
                continue
            if jet_type in self.jet_calib_param.variations[self.year]:
                # If the jet type has variations, we add them to the list
                # of variations available for this calibrator
                for variation in self.jet_calib_param.variations[self.year][jet_type]:
                    available_jet_variations +=[
                        f"{jet_type}_{variation}Up",
                        f"{jet_type}_{variation}Down"
                    ]
                    # we want to vary independently each jet type
        self._variations = list(sorted(set(available_jet_variations)))  # remove duplicates

    def apply_regression(self, jets, jet_type, regression_params=None):
        """
        Apply PNet regression to jets.
        
        Args:
            jets: Jets collection to apply regression on
            
        Returns:
            Dictionary with calibrated jet collection # TODO: change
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

        # An alternative is to apply the regression only to the jets that have the regression applied
        # but then the JEC would be wrong for these jets
        # Apply regression where mask is True, keep original values otherwise
        new_j_pt = ak.unflatten(reg_j_pt, nj)

        new_j_mass = ak.unflatten(reg_j_mass, nj)

        # Update the raw factor to 0 for the jets where regression is applied
        # because the regressed pt is the new pt raw
        new_raw_factor_flat = ak.zeros_like(j_flat['rawFactor'])
        new_raw_factor = ak.unflatten(new_raw_factor_flat, nj)
        
        # Replace the PT and Mass variables in the original jets collection
        reg_mask_unflatten=ak.unflatten(reg_mask, nj)
        jets_regressed = copy.copy(jets)
        jets_regressed = ak.with_field(jets_regressed, new_j_pt, 'pt')
        jets_regressed = ak.with_field(jets_regressed, new_j_mass, 'mass')
        jets_regressed = ak.with_field(jets_regressed, new_raw_factor, 'rawFactor')

        return jets_regressed, reg_mask_unflatten

class MuonsRochesterCalibrator(Calibrator):
    """
    Applies Rochester momentum corrections to muon pT for Run 2 UL samples.
    Uses the official CMS RoccoR C++ code compiled as a shared library.
    Data    → kScaleDT
    MC      → kSpreadMC (gen-matched) or kSmearMC (no gen match)
    Variations (MC only), chosen by `lepton_scale_factors.muon_sf.rochester.variations`:
    - "total":   muon_roccorUp/Down = pt * (SF ± err), err = official RoccoR total uncertainty
                 (RMS of the 100 stat replicas and the 4 syst sets in quadrature).
    - "sources": muon_roccor_{stat,Zpt,Ewk,deltaM,Ewk2}Up/Down = pt * (SF ± delta), one per
                 error set; stat delta = RMS of the replicas (>= 0), syst delta = signed
                 f(set) - f(nominal), so "Up" follows the set and may lower the pt.
                 The sources summed in quadrature give the "total" err.
    """

    name = "muons_rochester"
    has_variations = True
    isMC_only = False
    calibrated_collections = ["Muon.pt", "Muon.pt_original"]
    # Names of the RoccoR UL error sets 1..5 (set 0 is the nominal)
    sources = ["stat", "Zpt", "Ewk", "deltaM", "Ewk2"]

    def __init__(self, params, metadata, do_variations=True, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)
        self._year = metadata["year"]
        self.isMC  = metadata["isMC"]
        self.roccor_params = self.params.lepton_scale_factors.muon_sf.rochester

        if not self.roccor_params.apply.get(self._year, False):
            self.enabled = False
            self._variations = []
            self.calibrated_collections = []
            return

        self.enabled = True
        self.mode = self.roccor_params.get("variations", "total")
        if self.mode not in ("total", "sources"):
            raise ValueError(f"rochester.variations must be 'total' or 'sources', got '{self.mode}'")
        print(f"[RochesterCalibrator] Loaded for year {self._year} from {self.roccor_params.txt_file[self._year]}")
        self.rc = RoccoRWrapper(
            txt_file=self.roccor_params.txt_file[self._year],
            so_path=self.roccor_params.so_path,
        )
        if len(self.rc.nmem) - 1 != len(self.sources):
            raise ValueError(f"Expected {len(self.sources)} RoccoR error sets, file has NMEM {self.rc.nmem}")
        if not self.isMC:
            self._shift_names = []
        elif self.mode == "total":
            self._shift_names = ["muon_roccor"]
        else:
            self._shift_names = [f"muon_roccor_{src}" for src in self.sources]
        self._variations = [n + ud for n in self._shift_names for ud in ("Up", "Down")]

    def initialize(self, events):
        if not self.enabled:
            return

        mu = events.Muon
        self.muons = ak.with_field(mu, mu.pt, "pt_original")
        counts  = ak.num(mu)
        mu_flat = ak.flatten(mu)

        charge = ak.to_numpy(mu_flat.charge).astype(np.int32)
        pt     = ak.to_numpy(mu_flat.pt).astype(np.float64)
        eta    = ak.to_numpy(mu_flat.eta).astype(np.float64)
        phi    = ak.to_numpy(mu_flat.phi).astype(np.float64)

        shifts = {}
        if self.isMC:
            has_gen = ak.to_numpy(ak.flatten(mu.genPartIdx >= 0))
            gen_pt  = ak.to_numpy(ak.flatten(
                ak.where(mu.genPartIdx >= 0, mu.matched_gen.pt, ak.zeros_like(mu.pt))
            )).astype(np.float64)
            nl  = ak.to_numpy(mu_flat.nTrackerLayers).astype(np.int32)
            # Drawn from the event number, luminosity block, eta and phi of the muon, so
            # that it does not depend on the chunk, the file or the other muons.
            u = object_uniform(events["event"], events["luminosityBlock"], mu.eta, mu.phi,
                               stream="muon_rochester")

            # kSpreadMC for gen-matched muons, kSmearMC for the others,
            # each evaluated only on its own subset
            g, ng = has_gen, ~has_gen
            spread_args = (charge[g], pt[g], eta[g], phi[g], gen_pt[g])
            smear_args = (charge[ng], pt[ng], eta[ng], phi[ng], nl[ng], u[ng])
            sf_nom = np.empty_like(pt)
            sf_nom[g] = self.rc.kSpreadMC(*spread_args)
            sf_nom[ng] = self.rc.kSmearMC(*smear_args)
            if self.do_variations:
                # Shift of the SF for each error set, shape (n_sets, n_muons)
                deltas = np.empty((len(self.sources), len(pt)))
                deltas[:, g] = self.rc.set_deltas(self.rc.kSpreadMC, *spread_args)
                deltas[:, ng] = self.rc.set_deltas(self.rc.kSmearMC, *smear_args)
                if self.mode == "total":
                    deltas = np.sqrt(np.sum(deltas**2, axis=0, keepdims=True))
                shifts = dict(zip(self._shift_names, deltas))
        else:
            sf_nom  = self.rc.kScaleDT(charge, pt, eta, phi)

        # Keep the uncorrected pt where the factor is not positive (or NaN): kSmearMC can
        # give that for badly reconstructed, non gen-matched muons. A muon with a bad
        # nominal factor stays uncorrected in every variation too.
        bad_nom = ~(sf_nom > 0)
        sf_nom = np.where(bad_nom, 1.0, sf_nom)

        def corrected(sf):
            return ak.unflatten(pt * np.where(sf > 0, sf, 1.0), counts)

        self.pt_corr = {"nominal": corrected(sf_nom)}
        for name, delta in shifts.items():
            # A shift as large as the nominal factor is not physical (it would make
            # SF - |delta| <= 0): no variation for that muon, it keeps the nominal pt
            delta = np.where(bad_nom | (np.abs(delta) >= sf_nom), 0.0, delta)
            self.pt_corr[name + "Up"] = corrected(sf_nom + delta)
            self.pt_corr[name + "Down"] = corrected(sf_nom - delta)

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        if not self.enabled:
            return {}
        # Variations not computed (other calibrators' or do_variations=False) -> nominal
        pt = self.pt_corr.get(variation, self.pt_corr["nominal"])
        return {"Muon.pt": pt, "Muon.pt_original": self.muons["pt_original"]}
