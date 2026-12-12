from ..weights import WeightWrapper, WeightLambda, WeightData, WeightDataMultiVariation
import numpy as np
import awkward as ak

from pocket_coffea.lib.scale_factors import (
    sf_ele_reco,
    sf_ele_id,
    sf_ele_promptmva,
    sf_photon,
    sf_ele_trigger,
    sf_mu,
    sf_mu_promptmva,
    sf_btag,
    sf_btag_calib,
    sf_ctag,
    sf_ctag_calib,
    sf_jet_puId,
    sf_L1prefiring,
    sf_pileup_reweight,
    sf_partonshower_isr,
    sf_partonshower_fsr
)


### Simple WeightWrappers from functions defined in the lib

genWeight = WeightLambda.wrap_func(
    name="genWeight",
    function=lambda params, metadata, events, size, shape_variations:
            events.genWeight,
    has_variations=False
    )

signOfGenWeight = WeightLambda.wrap_func(
    name="signOf_genWeight",
    function=lambda params, metadata, events, size, shape_variations:
       np.sign(events.genWeight),
    has_variations=False
    )

lumi = WeightLambda.wrap_func(
    name="lumi",
    function=lambda params, metadata, events, size, shape_variations:
        np.ones(len(events)) * params.lumi.picobarns[metadata["year"]]["tot"],
    has_variations=False
    )


XS = WeightLambda.wrap_func(
    name = "XS",
    function = lambda params, metadata, events, size, shape_variations:
        np.ones(len(events)) * float(metadata["xsec"]),
    has_variations=False
)


pileup = WeightLambda.wrap_func(
    name="pileup",
    function=lambda params, metadata, events, size, shape_variations:
        sf_pileup_reweight(params, events, metadata["year"]),
    has_variations=True  # no list of variations it means only up and down
    )


SF_ele_reco = WeightLambda.wrap_func(
    name="sf_ele_reco",
    function=lambda params, metadata, events, size, shape_variations:
        sf_ele_reco(params, events, metadata["year"]),
    has_variations=True
    )

SF_ele_id = WeightLambda.wrap_func(
    name="sf_ele_id",
    function=lambda params, metadata, events, size, shape_variations:
        sf_ele_id(params, events, metadata["year"]),
    has_variations=True
    )

SF_ele_promptMVA = WeightLambda.wrap_func(
    name="sf_ele_promptMVA",
    function=lambda params, metadata, events, size, shape_variations:
        sf_ele_promptmva(params, events, metadata["year"]),
    has_variations=True
    )

SF_ele_trigger = WeightLambda.wrap_func(
    name="sf_ele_trigger",
    function=lambda params, metadata, events, size, shape_variations: sf_ele_trigger(
        params, events, metadata["year"]
    ),
    has_variations=True,
)

SF_mu_id = WeightLambda.wrap_func(
    name="sf_mu_id",
    function=lambda params, metadata, events, size, shape_variations:
        sf_mu(params, events, metadata["year"], 'id'),
    has_variations=True
    )

SF_mu_iso = WeightLambda.wrap_func(
    name="sf_mu_iso",
    function=lambda params, metadata, events, size, shape_variations:
        sf_mu(params, events, metadata["year"], 'iso'),
    has_variations=True
    )

SF_mu_trigger = WeightLambda.wrap_func(
    name="sf_mu_trigger",
    function=lambda params, metadata, events, size, shape_variations:
        sf_mu(params, events, metadata["year"], 'trigger'),
    has_variations=True
    )

SF_mu_promptMVA = WeightLambda.wrap_func(
    name="sf_mu_promptMVA",
    function=lambda params, metadata, events, size, shape_variations:
        sf_mu_promptmva(params, events, metadata["year"], 'promptMVA'),
    has_variations=True
    )


SF_L1prefiring = WeightLambda.wrap_func(
    name="sf_L1prefiring",
    function=lambda params, metadata, events, size, shape_variations:
        sf_L1prefiring(events),
    has_variations=True
    )


SF_PSWeight_isr = WeightLambda.wrap_func(
    name="sf_partonshower_isr",
    function=lambda params, metadata, events, size, shape_variations:
        sf_partonshower_isr(events),
    has_variations=True
    )

SF_PSWeight_fsr = WeightLambda.wrap_func(
    name="sf_partonshower_fsr",
    function=lambda params, metadata, events, size, shape_variations:
        sf_partonshower_fsr(events),
    has_variations=True
    )


def sf_lhe_scale_central(events, ref_index=4):
    """Reweight each event from the generator central QCD scale to the central
    scale of the LHE reweighting card.

    NanoAOD stores LHEScaleWeight = w_var / w_orig, with w_orig = LHEWeight_originalXWGTUP,
    and genWeight = w_orig * (scale weight of the generator central scale).
    For standard samples the generator central scale is the card's central scale
    (LHEScaleWeight[4] == 1 and genWeight == LHEWeight_originalXWGTUP), so the factor is 1.
    If a sample was generated with a different central scale than the one the
    reweighting card was built around (e.g. the Run 3 4FS ttbb samples TTBB-TTto*, generated
    with muF x 2 while the card is centred on the Run 2 muF, so that genWeight corresponds to
    LHEScaleWeight[5]), this weight moves the nominal to the card's central scale:

        factor = LHEScaleWeight[ref_index] * LHEWeight_originalXWGTUP / genWeight

    With this nominal, the standard scale variations (sf_qcd_renorm_scale / sf_qcd_factor_scale,
    ratios to LHEScaleWeight[4]) are the correct variations around it.
    Events without exactly 9 LHEScaleWeight entries, or with genWeight == 0, get factor 1.

    Note: the normalisation (sum_genweights) is not changed by this weight, so the total
    yield of the sample changes by the average factor. Apply it only to the samples
    that need it (by sample in the weights configuration).
    """
    w = events.LHEScaleWeight
    gen = events.genWeight
    ok = (ak.num(w, axis=1) == 9) & (gen != 0)
    w = ak.fill_none(ak.pad_none(w, 9, axis=1)[:, ref_index], 1.0)
    den = ak.where(gen != 0, gen, 1.0)
    return ak.where(ok, w * events.LHEWeight.originalXWGTUP / den, 1.0)


SF_LHE_scale_central = WeightLambda.wrap_func(
    name="sf_lhe_scale_central",
    function=lambda params, metadata, events, size, shape_variations:
        sf_lhe_scale_central(events),
    has_variations=False
    )


SF_pho_pxseed = WeightLambda.wrap_func(
    name="sf_pho_pxseed",
    function=lambda params, metadata, events, size, shape_variations:
        sf_photon(params, events, metadata["year"], 'pxseed'),
    has_variations=True
    )

SF_pho_id = WeightLambda.wrap_func(
    name="sf_pho_id",
    function=lambda params, metadata, events, size, shape_variations:
        sf_photon(params, events, metadata["year"], 'id'),
    has_variations=True
    )

########################################
# Btag scale factors have weights depending on the shape_variation

class SF_btag(WeightWrapper):
    name = "sf_btag"
    has_variations = True

    def __init__(self, params, metadata):
        super().__init__(params, metadata)
        # Getting the variations from the parameters depending on the year
        self._variations = params.systematic_variations.weight_variations.sf_btag[metadata["year"]]
        self.jet_coll = params.jet_scale_factors.jet_collection.btag

    def compute(self, events, size, shape_variation):
        
        if shape_variation == "nominal":
            out = sf_btag(self._params,
                          events[self.jet_coll],
                          self._metadata["year"],
                          # Assuming n*JetCollection* is defined
                          njets=events[f"n{self.jet_coll}"],
                          variations=["central"] + self._variations,
                          )
            # This is a dict with variation: [nom, up, down]
            return WeightDataMultiVariation(
                name = self.name,
                nominal = out["central"][0],
                variations = self._variations,
                up = [out[var][1] for var in self._variations],
                down = [out[var][2] for var in self._variations]
            )


        elif shape_variation.startswith("AK4") and "JES" in shape_variation:
            out = sf_btag(self._params,
                                events[self.jet_coll],
                                self._metadata["year"],
                                # Assuming n*JetCollection* is defined
                                njets=events[f"n{self.jet_coll}"],
                                variations=[shape_variation],
                                )
            return WeightData(
                name = self.name,
                nominal = out["central"][0]
                )       
            
        else:
            out = sf_btag(self._params,
                          events[self.jet_coll],
                          self._metadata["year"],
                          # Assuming n*JetCollection* is defined
                          njets=events[f"n{self.jet_coll}"],
                          variations=["central"],
                          )
            return WeightData(
                name = self.name,
                nominal = out["central"][0]
            )

class SF_btag_calib(WeightWrapper):
    name = "sf_btag_calib"
    has_variations = False

    def __init__(self, params, metadata):
        super().__init__(params, metadata)
        self.jet_coll = params.jet_scale_factors.jet_collection.btag

    def compute(self, events, size, shape_variation):
        jetsHt = ak.sum(events[self.jet_coll].pt, axis=1)
        out = sf_btag_calib(self._params,
                            sample=self._metadata["sample"],
                            year=self._metadata["year"],
                            # Assuming n*JetCollection* is defined
                            njets=events[f"n{self.jet_coll}"],
                            jetsHt=jetsHt
                            )
        return WeightData(
            name = self.name,
            nominal = out, #out[0] only if has_variations = True
            #up = out[1],
            #down = out[2]
            )


########################################
# Ctag scale factors have weights depending on the shape_variation

class SF_ctag(WeightWrapper):
    name = "sf_ctag"
    has_variations = True

    def __init__(self, params, metadata):
        super().__init__(params, metadata)
        # Getting the variations from the parameters depending on the year
        self._variations = params.systematic_variations.weight_variations.sf_ctag[metadata["year"]]
        self.jet_coll = params.jet_scale_factors.jet_collection.ctag

    def compute(self, events, size, shape_variation):
        
        if shape_variation == "nominal":
            out = sf_ctag(self._params,
                          events[self.jet_coll],
                          self._metadata["year"],
                          # Assuming n*JetCollection* is defined
                          njets=events[f"n{self.jet_coll}"],
                          variations=["central"] + self._variations,
                          )
            # This is a dict with variation: [nom, up, down]
            return WeightDataMultiVariation(
                name = self.name,
                nominal = out["central"][0],
                variations = self._variations,
                up = [out[var][1] for var in self._variations],
                down = [out[var][2] for var in self._variations]
            )
        else:
            #only the nominal weight for shape variations != nominal
            out = sf_ctag(self._params,
                          events[self.jet_coll],
                          self._metadata["year"],
                          # Assuming n*JetCollection* is defined
                          njets=events[f"n{self.jet_coll}"],
                          variations=["central"],
                          )
            return WeightData(
                name = self.name,
                nominal = out["central"][0]
            )

class SF_ctag_calib(WeightWrapper):
    name = "sf_ctag_calib"
    has_variations = True

    def __init__(self, params, metadata):
        super().__init__(params, metadata)
        self.jet_coll = params.jet_scale_factors.jet_collection.ctag

    def compute(self, events, size, shape_variation):
        jetsHt = ak.sum(events[self.jet_coll].pt, axis=1)
        out = sf_ctag_calib(self._params,
                            dataset=self._metadata["dataset"],
                            year=self._metadata["year"],
                            # Assuming n*JetCollection* is defined
                            njets=events[f"n{self.jet_coll}"],
                            jetsHt=jetsHt
                            )
        return WeightData(
            name = self.name,
            nominal = out[0],
            up = out[1],
            down = out[2]
            )

#############################################################
class SF_jet_puId(WeightWrapper):
    name = "sf_jet_puId"
    has_variations = True

    def __init__(self, params, metadata):
        super().__init__(params, metadata)
        self.jet_coll = params.jet_scale_factors.jet_collection.puId

    def compute(self, events, size, shape_variation):
        out = sf_jet_puId(self._params,
                          events[self.jet_coll],
                          year=self._metadata["year"],
                          # Assuming n*JetCollection* is defined
                          njets=events[f"n{self.jet_coll}"],
                          )
        return WeightData(
            name = self.name,
            nominal = out[0],
            up = out[1],
            down = out[2]
            )


    
# List with default classes for common weights
common_weights = [
    genWeight,
    signOfGenWeight,
    lumi,
    XS,
    pileup,
    SF_ele_reco,
    SF_ele_id,
    SF_ele_promptMVA,
    SF_ele_trigger,
    SF_pho_pxseed,
    SF_pho_id,
    SF_mu_id,
    SF_mu_iso,
    SF_mu_promptMVA,
    SF_mu_trigger,
    SF_btag,
    SF_btag_calib,
    SF_ctag,
    SF_ctag_calib,
    SF_jet_puId,
    SF_PSWeight_isr,
    SF_PSWeight_fsr,
    SF_LHE_scale_central,
]



