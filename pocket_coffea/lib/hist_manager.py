import hist
import awkward as ak
from collections import defaultdict
from coffea.analysis_tools import PackedSelection
from typing import List, Tuple
from dataclasses import dataclass, field
from copy import deepcopy
import logging
from .weights.weights_manager import get_weights_by_cat_var, get_weights_by_cat_var_subsample


@dataclass
class Axis:
    field: str  # variable to plot
    label: str  # human readable label for the axis
    bins: int = None
    start: float = None
    stop: float = None
    coll: str = "events"  # Collection or events or metadata or custom
    name: str = None  # Identifier of the axis: By default is built as coll.field, if not provided
    pos: int = None  # index in the collection to plot. If None plot all the objects on the same histogram
    type: str = "regular"  # regular/variable/integer/intcat/strcat
    transform: str = None
    lim: Tuple[float] = (0, 0)
    underflow: bool = True
    overflow: bool = True
    growth: bool = False


@dataclass
class HistConf:
    axes: List[Axis]
    storage: str = "weight"
    autofill: bool = True  # Handle the filling automatically
    variations: bool = True
    only_variations: List[str] = None
    exclude_samples: List[str] = None
    only_samples: List[str] = None
    exclude_categories: List[str] = None
    only_categories: List[str] = None
    no_weights: bool = False  # Do not fill the weights
    metadata_hist: bool = False  # Non-event variables, for processing metadata
    hist_obj = None
    collapse_2D_masks = False  # if 2D masks are applied on the events
    # and the data_ndim=1, when collapse_2D_mask=True the OR
    # of the masks on the axis=2 is performed to get the mask
    # on axis=1, otherwise an exception is raised
    collapse_2D_masks_mode = "OR"  # Use OR or AND to collapse 2D masks for data_ndim=1 if collapse_2D_masks == True

    def serialize(self):
        out = {**self.__dict__}
        out["axes"] = []
        for a in self.axes:
            ax_dict = {}
            for k,v in a.__dict__.items():
                if k !="transform":
                    ax_dict[k] = v
        return out


def get_hist_axis_from_config(ax: Axis):
    if ax.name == None:
        ax.name = f"{ax.coll}.{ax.field}"
    if ax.type == "regular" and isinstance(ax.bins, list):
        ax.type = "variable"
    if ax.type == "regular":
        return hist.axis.Regular(
            name=ax.name,
            bins=ax.bins,
            start=ax.start,
            stop=ax.stop,
            label=ax.label,
            transform=ax.transform,
            overflow=ax.overflow,
            underflow=ax.underflow,
            growth=ax.growth,
        )
    elif ax.type == "variable":
        if not isinstance(ax.bins, list):
            raise ValueError(
                "A list of bins edges is needed as 'bins' parameters for a type='variable' axis"
            )
        return hist.axis.Variable(
            ax.bins,
            name=ax.name,
            label=ax.label,
            overflow=ax.overflow,
            underflow=ax.underflow,
            growth=ax.growth,
        )
    elif ax.type == "int":
        return hist.axis.Integer(
            name=ax.name,
            start=ax.start,
            stop=ax.stop,
            label=ax.label,
            overflow=ax.overflow,
            underflow=ax.underflow,
            growth=ax.growth,
        )
    elif ax.type == "intcat":
        # hist.axis.IntCategory has no `underflow` (categories have only an overflow
        # "other" bin); passing underflow= raises TypeError, so it is dropped here.
        return hist.axis.IntCategory(
            ax.bins,
            name=ax.name,
            label=ax.label,
            overflow=ax.overflow,
            growth=ax.growth,
        )
    elif ax.type == "strcat":
        return hist.axis.StrCategory(
            ax.bins, name=ax.name, label=ax.label, growth=ax.growth
        )


def weights_cache(fun):
    '''
    Function decorator to cache the broadcast+masked weight, keyed by
    (category, subsample, variation).

    The cache is used whenever the mask is per-event (ndim==1): both the plain per-event
    weight (data_structure ndim<=1) and the collection broadcast (data_structure ndim==2)
    are deterministic functions of (category, subsample, variation) once the caller makes
    `category` collection-specific for the ndim==2 case (so histograms sharing a
    collection reuse the broadcast while different collections do not collide).

    A 2D mask (a cut on the collection) is NOT cached: the broadcast then depends on the
    full collection mask rather than on the cached data_structure.
    '''
    def inner(self, category, subsample, variation, weight, mask, data_structure):
        if mask.ndim == 1:
            name = (category, subsample, variation)
            if name not in self._weights_cache:
                self._weights_cache[name] = fun(self, weight, mask, data_structure)
            return self._weights_cache[name]
        else:
            # 2D mask (cut on the collection): do not cache
            return fun(self, weight, mask, data_structure)
    return inner

class HistManager:
    def __init__(
        self,
        hist_config,
        year,
        sample,
        has_subsamples,
        subsamples,
        categories_config,
        variations_config,
        weights_manager,
        calibrators_manager,
        processor_params,
        custom_axes=None,
        isMC=True,
    ):
        self.processor_params = processor_params
        self.isMC = isMC
        self.year = year
        self.sample = sample
        self.has_subsamples = has_subsamples
        self.subsamples = subsamples
        self.weights_manager = weights_manager
        self.calibrators_manager = calibrators_manager
        self.histograms = defaultdict(dict)
        self.variations_config = variations_config
        self.categories_config = categories_config
        self.available_categories = set(self.categories_config.keys())
        self.available_weights_variations = ["nominal"]
        self.available_shape_variations = []
        # This dictionary is used to store the weights in some cases for performance reaso
        self._weights_cache = {}
        # Caches the ones-like data structure (collection layout after masking) per
        # (collection, category, subsample) so histograms sharing a collection don't
        # rebuild it. Both caches are cleared per shape-variation in fill_histograms.
        self._data_structure_cache = {}

        # We take the variations config and we build the available variations
        # for each category and for the whole sample (if MC)
        # asking to the WeightsManager the available variations for the current specific chunk and metadata.
        self.available_weights_variations_bycat = defaultdict(list)
        self.available_shape_variations_bycat = defaultdict(list)
        # Variations by subsabples
        if self.has_subsamples:
            self.available_weights_variations_bysubsample = {
                sub : [] for sub in self.subsamples
            }
            self.available_weights_variations_bysubsample_bycat = {
                sub : defaultdict(list) for sub in self.subsamples
            } 
            self.available_shape_variations_bysubsample = {
                sub : [] for sub in self.subsamples
            } 
            self.available_shape_variations_bysubsample_bycat = {
                sub : defaultdict(list) for sub in self.subsamples
            }
        else:
            self.available_weights_variations_bysubsample = None
            self.available_weights_variations_bysubsample_bycat = None
            self.available_shape_variations_bysubsample = None
            self.available_shape_variations_bysubsample_bycat = None
            
            
        if self.isMC:
            # Weights variations
            # This is checking only the full samples weights
            for cat, weights in self.variations_config["weights"].items():
                self.available_weights_variations_bycat[cat].append("nominal")
                for weight in weights:
                    # Ask the WeightsManager the available variations
                    vars = self.weights_manager.get_available_modifiers_byweight(weight)
                    self.available_weights_variations += vars
                    self.available_weights_variations_bycat[cat] += vars

            # By subsample
            if self.has_subsamples:
                for subsample in self.subsamples:
                    weights_by_subsample = self.variations_config["by_subsample"][f"{sample}__{subsample}"]["weights"]
                    for cat, weights in weights_by_subsample.items():
                        for weight in weights:
                            # Ask the WeightsManager the available variations
                            vars = self.weights_manager.get_available_modifiers_byweight(weight)
                            self.available_weights_variations_bysubsample[subsample] += vars
                            self.available_weights_variations_bysubsample_bycat[subsample][cat] += vars
                    
            # Shape variations
            for cat, vars in self.variations_config["shape"].items():
                # Ask the calibrators manager for available variations. 
                # Each calibrator handles the available variations
                for var in vars:
                    variations = self.calibrators_manager.get_available_variations(var)
                    self.available_shape_variations += variations
                    self.available_shape_variations_bycat[cat] += variations

            # shape variations by subsamples
            if self.has_subsamples:
                for subsample in self.subsamples:
                    for cat, vars in self.variations_config["by_subsample"][f"{sample}__{subsample}"]["shape"].items():
                        for var in vars:
                            variations = self.calibrators_manager.get_available_variations(var)
                            self.available_shape_variations_bysubsample[subsample] += variations
                            self.available_shape_variations_bysubsample_bycat[subsample][cat] += variations

        else:  # DATA
            # Add a "weight_variation" nominal for data in each category
            for cat in self.categories_config.keys():
                self.available_weights_variations += ["nominal"]
                self.available_weights_variations_bycat[cat].append("nominal")
                
        # Reduce to set over all the categories
        self.available_weights_variations = set(self.available_weights_variations)
        self.available_shape_variations = set(self.available_shape_variations)
        if self.has_subsamples:
            self.available_weights_variations_bysubsample = {
                sub: set(vars) for sub, vars in self.available_weights_variations_bysubsample.items()
            }
            self.available_shape_variations_bysubsample = {
                sub: set(vars) for sub, vars in self.available_shape_variations_bysubsample.items()
            }
        # Prepare the variations Axes summing all the required variations
        # The variation config is organized as the weights one, by sample and by category, and by subsample
        
        for name, hcfg in deepcopy(hist_config).items():
            # Check if the histogram is active for the current sample
            # We only check for the parent sample, not for subsamples
            if hcfg.only_samples != None:
                if sample not in hcfg.only_samples:
                    continue
            elif hcfg.exclude_samples != None:
                if sample in hcfg.exclude_samples:
                    continue
            # Now we handle the selection of the categories
            cats = []
            for c in self.available_categories:
                if hcfg.only_categories != None:
                    if c in hcfg.only_categories:
                        cats.append(c)
                elif hcfg.exclude_categories != None:
                    if c not in hcfg.exclude_categories:
                        cats.append(c)
                else:
                    cats.append(c)
            # Update the histConf to save the only category
            hcfg.only_categories = list(sorted(cats))
            # Create categories axis
            cat_ax = hist.axis.StrCategory(
                hcfg.only_categories, name="cat", label="Category", growth=False
            )

            # Look over subsamples as we have different variataions for each subsample
            # IF there are no subsamples the subsample == sample
            for subsample in self.subsamples:
                hcfg_sub = deepcopy(hcfg)
                # Variation axes
                if hcfg_sub.variations:
                    # Get all the variation
                    if self.has_subsamples:
                        allvariat = set.union(self.available_weights_variations, self.available_shape_variations,
                                        self.available_weights_variations_bysubsample[subsample],
                                        self.available_shape_variations_bysubsample[subsample])
                    else:
                        allvariat = set.union(self.available_weights_variations, self.available_shape_variations)

                    if hcfg_sub.only_variations != None:
                        # expand wild card and Up/Down
                        only_variations = []
                        for var in hcfg_sub.only_variations:
                            # Check if it is a calibrator name wildcard
                            # an empty string is returned if the calibrator is not found
                            only_variations_calib = self.calibrators_manager.get_available_variations(var)
                            if len(only_variations_calib)>0:
                                only_variations += only_variations_calib
                            else:
                                # Just use the one explicitely asked
                                only_variations.append(var)

                        # filtering the variation list with the available ones
                        allvariat = set(
                            filter(lambda v: v in only_variations or v == "nominal", allvariat)
                        )
                    # sorted is needed to assure to have always the same order for all chunks
                    hcfg_sub.only_variations = list(sorted(set(allvariat)))
                else:
                    hcfg_sub.only_variations = ["nominal"]
                # Defining the variation axis
                var_ax = hist.axis.StrCategory(
                    hcfg_sub.only_variations, name="variation", label="Variation", growth=False
                )

                # Axis in the configuration + custom axes
                if self.isMC:
                    all_axes = [cat_ax, var_ax]
                else:
                    # no variation axis for data
                    all_axes = [cat_ax]
                # the custom axis get included in the hcfg for future use
                hcfg_sub.axes = custom_axes + hcfg_sub.axes
                # Then we add those axes to the full list
                for ax in hcfg_sub.axes:
                    all_axes.append(get_hist_axis_from_config(ax))
                # Creating an histogram object for each subsample
                # Build the histogram object with the additional axes
                hcfg_sub.hist_obj = hist.Hist(
                    *all_axes, storage=hcfg_sub.storage, name="Counts"
                )
                # Save the hist in the configuration and store the full config object
                self.histograms[subsample][name] = hcfg_sub

    def get_histograms(self, subsample):
        # Exclude by default metadata histo
        return {
            key: h.hist_obj
            for key, h in self.histograms[subsample].items()
            if not h.metadata_hist
        }

    def get_metadata_histograms(self, subsample):
        return {
            key: h.hist_obj
            for key, h in self.histograms[subsample].items()
            if h.metadata_hist
        }

    def get_histogram(self, subsample, name):
        return self.histograms[subsample].get(name, None)

    def fill_histograms(
        self,
        events,
        categories,
        shape_variation="nominal",
        subsamples=None,  # This is a dictionary with name:ak.Array(bool)
        custom_fields=None,
        custom_weight=None,  # it should be a dictionary {variable:weight}
        metadata=None,  # chunk metadata dict; defaults to events.metadata
    ):
        '''
        We loop on the configured histograms only
        Doing so the catergory, sample, variation selections are handled correctly (by the constructor).

        Custom_fields is a dict of additional array. The expected lenght of the first dimension is the number of
        events. The categories mask will be applied.
        '''

        if metadata is None:
            metadata = events.metadata

        # Preload full-sample weights for all categories (MC and data).
        # The categories without weights of their own share the same inclusive arrays:
        # one copy per category would grow as events x variations x categories.
        weights = {}
        shared_weights = {}
        for category in self.available_categories:
            weights[category] = get_weights_by_cat_var(
                self.available_weights_variations_bycat[category],
                self.weights_manager, category, shape_variation, shared=shared_weights,
            )

        # Preload subsample-specific weights.
        # weights_sub[subsample][category][variation] holds the subsample weight for
        # the variations explicitly defined for that subsample; all other variations
        # fall back to the nominal subsample weight via dict.get() at fill time.
        # Also preloaded for data: the configurator allows (non-isMC_only) by-subsample
        # weights on data, and an unweighted subsample simply returns ones, so this is a
        # no-op for the common data case but applies the weight when one is configured.
        weights_sub = {}
        if self.has_subsamples:
            for subsample in self.subsamples:
                weights_sub[subsample] = {}
                shared_weights_sub = {}
                for category in self.available_categories:
                    avail = set(self.available_weights_variations_bysubsample_bycat[subsample][category]) | {"nominal"}
                    weights_sub[subsample][category] = get_weights_by_cat_var_subsample(
                        avail, self.weights_manager,
                        self.sample + "__" + subsample, category, shape_variation,
                        shared=shared_weights_sub,
                    )

        # Cleaning the per-shape-variation caches between calls.
        self._weights_cache.clear()
        self._data_structure_cache.clear()

        # Precompute the (category, subsample) event masks and their emptiness ONCE: they
        # do not depend on the histogram, so recomputing `cat_mask & subs_mask` and
        # `ak.sum(mask)==0` for every histogram (as the inner loop used to) is wasteful.
        cat_masks_list = list(categories.get_masks())
        subs_masks_list = list(subsamples.get_masks())
        combined_masks = {}
        for _category, _cat_mask in cat_masks_list:
            for _subsample, _subs_mask in subs_masks_list:
                _m = _cat_mask & _subs_mask
                combined_masks[(_category, _subsample)] = (_m, ak.sum(_m) == 0)

        # Looping on the histograms to read the values only once
        # Then categories, subsamples and weights are applied and masked correctly
        # ASSUNTION, the histograms are the same for each subsample
        # we can take the configuration of the first subsample
        for name, histo in self.histograms[self.subsamples[0]].items():
            # logging.info(f"\thisto: {name}")
            if not histo.autofill:
                continue
            if histo.metadata_hist:
                continue  # TODO dedicated function for metadata histograms

            # Check if a shape variation is under processing and
            # if the current histogram does not require that variation for any subsample
            if (
                shape_variation != "nominal"
                and not any(
                    shape_variation in self.histograms[sub][name].hist_obj.axes["variation"]
                    for sub in self.subsamples
                )
            ):
                continue

            # Get the filling axes --> without any masking.
            # The flattening has to be applied as the last step since the categories and subsamples
            # work at event level

            fill_categorical = {}
            fill_numeric = {}
            data_ndim = None
            # Collection whose (masked) layout the ndim==2 broadcast follows. Used to key
            # the data-structure and weight-broadcast caches so histograms on the same
            # collection reuse them while different collections do not collide.
            data_coll = None

            for ax in histo.axes:
                # Checkout the collection type
                if ax.type in ["regular", "variable", "int"]:
                    if ax.coll == "events":
                        # These are event level information
                        data = events[ax.field]
                    elif ax.coll == "metadata":
                        data = metadata[ax.field]
                    elif ax.coll == "custom":
                        # taking the data from the custom_fields argument
                        # IT MUST be a per-event number, so we expect an array to mask
                        data = custom_fields[ax.field]
                    else:
                        if ax.coll not in events.fields:
                            raise ValueError(
                                f"Collection {ax.coll} not found in events!"
                            )

                        if ax.field not in events[ax.coll].fields:
                            ## ToDo. We need to enable skipping some hists, which may not be avialable.
                            ## It could be that some versions of NanoAOD do not contain certain variables, for example, the various Jet Tagger scores
                            ## At the moment, simply `continue` is not enough - it crashes elsewhere
                            ## continue
                            
                            raise ValueError( f"Varible {ax.field} not found in {ax.coll} Collection!")
                        
                        # General collections
                        if ax.pos == None:
                            data = events[ax.coll][ax.field]
                            # pos==None on a collection is the only source of ndim>1 data.
                            # All ndim>1 axes of a histogram must come from the SAME
                            # collection: the broadcast/data-structure caches assume a
                            # single per-event layout keyed by `data_coll`, and two
                            # collections may have different jagged counts per event (which
                            # would also break the shared flatten/fill). The data_ndim check
                            # below does NOT catch this since both collections are ndim==2.
                            if data_coll is not None and data_coll != ax.coll:
                                raise Exception(
                                    f"Histogram {name} mixes full-collection (pos=None) axes "
                                    f"from different collections ('{data_coll}' and '{ax.coll}'). "
                                    "All pos=None axes of a histogram must reference the same "
                                    "collection so their per-event layout matches."
                                )
                            data_coll = ax.coll
                        elif ax.pos >= 0:
                            data = ak.pad_none(
                                events[ax.coll][ax.field], ax.pos + 1, axis=1
                            )[:, ax.pos]
                        else:
                            raise Exception(
                                f"Invalid position {ax.pos} requested for collection {ax.coll}"
                            )

                    # Flattening
                    if data_ndim == None:
                        data_ndim = data.ndim
                    elif data_ndim != data.ndim:
                        raise Exception(
                            f"Incompatible shapes for Axis {ax} of hist {histo}"
                        )
                    # If we have multidim data we need to flatten it
                    # but we will do it after the event masking of each category

                    # Filling the numerical axes
                    fill_numeric[ax.name] = data

                #### --> end of numeric axes
                # Categorical axes (not appling the mask)
                else:
                    if ax.coll == "metadata":
                        data = metadata[ax.field]
                        fill_categorical[ax.name] = data
                    elif ax.coll == "custom":
                        # taking the data from the custom_fields argument
                        data = custom_fields[ax.field]
                        fill_categorical[ax.name] = data
                    else:
                        raise NotImplementedError()

            # Now the variables have been read for all the events
            # We need now to iterate on categories and subsamples
            # Mask the events, the weights and then flatten and remove the None correctly
            for category, _cat_mask in cat_masks_list:
                # Skip categories this histogram does not cover. The category axis is
                # growth=False and holds only histo.only_categories, so filling any other
                # category would silently land in the overflow bin (contaminating
                # flow-inclusive projections) on top of wasting the masking/flatten work.
                if category not in histo.only_categories:
                    continue
                # loop directly on subsamples
                for subsample, _subs_mask in subs_masks_list:
                    # logging.info(f"\t\tcategory {category}, subsample {subsample}")
                    # Use the mask and emptiness precomputed once for this (category,
                    # subsample) instead of recomputing them for every histogram.
                    mask, mask_is_empty = combined_masks[(category, subsample)]
                    # Skip empty categories and subsamples
                    if mask_is_empty:
                        continue

                    # Check if the required data is dim=1, per event,
                    # and the mask is by collection.
                    # In this case the mask is reduced to per-event mask
                    # doing a logical OR only if explicitely allowed by the user
                    # WARNING!! POTENTIAL PROBLEMATIC BEHAVIOUR
                    # The user must be aware of the behavior.

                    # Cache key for the by-event weight broadcast. Normally the masked
                    # weight is identical for every histogram in this (category, subsample,
                    # variation), so the plain category keeps the cache shared. But when a
                    # 2D category mask is collapsed below, the resulting 1D mask depends on
                    # this histogram's collapse mode, so the key must be per-histogram.
                    if data_ndim is not None and data_ndim > 1:
                        # 2D collection histogram: key the broadcast cache by the
                        # collection so histograms sharing it reuse the broadcast (used
                        # only when mask.ndim==1; a 2D mask below is not cached).
                        weight_cache_cat = f"{category}::coll::{data_coll}"
                    else:
                        weight_cache_cat = category
                    if data_ndim == 1 and mask.ndim > 1:
                        if histo.collapse_2D_masks:
                            weight_cache_cat = f"{category}::collapse::{name}"
                            if histo.collapse_2D_masks_mode == "OR":
                                mask = ak.any(mask, axis=1)
                            elif histo.collapse_2D_masks_mode == "AND":
                                mask = ak.all(mask, axis=1)
                            else:
                                raise Exception(
                                    "You want to collapse the 2D masks on 1D data but the `collapse_2D_masks_mode` is not 'AND/OR'"
                                )

                        else:
                            raise Exception(
                                "+++++ BE AWARE! This is a possible mis-behavior! +++++\n"
                                + f"You are trying to fill the histogram {name} with data of dimention 1 (variable by event)"
                                + "and masking it with a mask with more than 1 dimension (e.g. mask on Jets)\n"
                                + "This means that you are either performing a cut on a collections (e.g Jets),"
                                + " or you are using subsamples with cuts on collections.\n"
                                + "\n As an example of a bad behaviour would be saving the pos=1 of a collection e.g. `JetGood.pt[1]`\n"
                                + "while also having a 2D cut on the `JetGood` collection --> this is not giving you the second jet passing the cut!\n"
                                + "In that case the 2nd JetGood.pt will be always plotted even if masked by the 2D cut: in fact "
                                + "the 2D masks would be collapsed to the event dimension. \n\n"
                                + "If you really wish to save the histogram with a single value for event (data dim=1)"
                                + "you can do so by configuring the histogram with `collapse_2D_masks=True\n"
                                + "The 2D masks will be collapsed on the event dimension (axis=1) doing an OR (default) or an AND\n"
                                + "You can configure this behaviour with `collapse_2D_masks_mode='OR'/'AND'` in the histo configuration."
                            )

                    # Mask the variables and flatten them
                    # save the isnotnone and datastructure
                    # to be able to broadcast the weight
                    has_none_mask = False
                    all_axes_isnotnone = None
                    has_data_structure = False
                    data_structure = None
                    fill_numeric_masked = {}
                    # loop on the cached numerical filling
                    for field, data in fill_numeric.items():
                        masked_data = data[mask]
                        # For each field we need to mask and flatten
                        if data_ndim > 1:
                            # We need to flatten and
                            # save the data structure for weights propagation
                            if not has_data_structure:
                                # ones_like of the masked collection depends only on
                                # (collection, category, subsample); reuse it across
                                # histograms sharing the collection.
                                _ds_key = (data_coll, category, subsample)
                                data_structure = self._data_structure_cache.get(_ds_key)
                                if data_structure is None:
                                    data_structure = ak.ones_like(masked_data)
                                    self._data_structure_cache[_ds_key] = data_structure
                                has_data_structure = True
                            # flatten the data in one dimension
                            masked_data = ak.flatten(masked_data)

                        # check isnotnone AFTER the flattening
                        if not has_none_mask:  # this is the first axis analyzed
                            all_axes_isnotnone = ~ak.is_none(masked_data)
                            has_none_mask = True
                        else:
                            all_axes_isnotnone = all_axes_isnotnone & (
                                ~ak.is_none(masked_data)
                            )
                        # Save the data for the filling
                        fill_numeric_masked[field] = masked_data

                    # Now apply the isnone mask to all the numeric fields already masked
                    for key, value in fill_numeric_masked.items():
                        # we also convert it to numpy to speedup the hist filling
                        fill_numeric_masked[key] = ak.to_numpy(
                            value[all_axes_isnotnone], allow_missing=False
                        )

                    # Ok, now we have all the numerical axes with
                    # data that has been masked, flattened
                    # removed the none value --> now we need weights for each variation
                    if not histo.no_weights and self.isMC:
                        if shape_variation == "nominal":
                            # if we are working on nominal we fill all the weights variations
                            for variation in self.histograms[subsample][name].hist_obj.axes["variation"]:
                                if variation in self.available_shape_variations or (
                                    self.has_subsamples and
                                    variation in self.available_shape_variations_bysubsample[subsample]
                                ):
                                    # Skip shape variations (full-sample or subsample-specific)
                                    # when processing the nominal shape pass.
                                    continue
                                # Only weights variations, since we are working on nominal sample
                                # Check if this variation exists for this category
                                if variation not in weights[category]:
                                    # it means that the variation is in the axes only
                                    # because it is requested for another category or because the
                                    # variation is by subsample. 
                                    # In this case we fill with the nominal variation
                                    # We get the weights for the current category
                                    weight_varied = weights[category]["nominal"]
                                else:
                                    # We get the weights for the current category
                                    weight_varied = weights[category][variation]

                                # Get subsample-specific weight: use preloaded varied value if
                                # this variation is defined for the subsample, else fall back
                                # to the preloaded nominal subsample weight.
                                weight_sub = (
                                    weights_sub[subsample][category].get(
                                        variation, weights_sub[subsample][category]["nominal"]
                                    )
                                    if self.has_subsamples else 1.
                                )

                                # Broadcast and mask the weight (using the cached value if possible)
                                weight_varied = self.mask_and_broadcast_weight(
                                    weight_cache_cat,
                                    subsample,
                                    variation,
                                    (weight_varied*weight_sub) if self.has_subsamples else weight_varied,
                                    mask,
                                    data_structure,
                                )
                                if custom_weight != None and name in custom_weight:
                                    weight_varied = weight_varied * self.mask_and_broadcast_weight(
                                        f"{category}::customW::{name}",
                                        subsample,
                                        variation,
                                        custom_weight[
                                            name
                                        ],  # passing the custom weight to be masked and broadcasted
                                        mask,
                                        data_structure,
                                    )

                                # Then we apply the notnone mask
                                weight_varied = weight_varied[ak.to_numpy(all_axes_isnotnone)]
                                # Fill the histogram
                                try:
                                    self.histograms[subsample][name].hist_obj.fill(
                                        cat=category,
                                        variation=variation,
                                        weight=weight_varied,
                                        **{**fill_categorical, **fill_numeric_masked},
                                    )
                                except Exception as e:
                                    raise Exception(
                                        f"Cannot fill histogram: {name}, {histo} {e}"
                                    )
                        else:
                            # Check if this shape variation is requested for this category,
                            # either as a full-sample variation or as a subsample-specific one.
                            in_full_sample = shape_variation in self.available_shape_variations_bycat[category]
                            in_subsample   = (self.has_subsamples and
                                              shape_variation in self.available_shape_variations_bysubsample_bycat[subsample][category])
                            if not in_full_sample and not in_subsample:
                                # The variation is in the axis only because it is requested for another
                                # category or another subsample. We cannot fill with nominal here because
                                # the observable will differ under the shape variation.
                                continue
                                
                            # Working on shape variation! only nominal weights
                            # (also using the cache which is cleaned for each shape variation
                            # at the beginning of the function)
                            weight_nom = weights[category]["nominal"]
                            weight_sub = weights_sub[subsample][category]["nominal"] if self.has_subsamples else 1.
                                
                            weight_nom = self.mask_and_broadcast_weight(
                                weight_cache_cat,
                                subsample,
                                "nominal",
                                (weight_nom * weight_sub) if self.has_subsamples else weight_nom,
                                mask,
                                data_structure,
                            )

                            if custom_weight != None and name in custom_weight:
                                weight_nom = weight_nom * self.mask_and_broadcast_weight(
                                    f"{category}::customW::{name}",
                                    subsample,
                                    "nominal",
                                    custom_weight[
                                        name
                                    ],  # passing the custom weight to be masked and broadcasted
                                    mask,
                                    data_structure,
                                )
                            # Then we apply the notnone mask
                            weight_nom = weight_nom[all_axes_isnotnone]
                            # Fill the histogram
                            try:
                                self.histograms[subsample][name].hist_obj.fill(
                                    cat=category,
                                    variation=shape_variation,
                                    weight=weight_nom,
                                    **{**fill_categorical, **fill_numeric_masked},
                                )
                            except Exception as e:
                                raise Exception(
                                    f"Cannot fill histogram: {name}, {histo} {e}"
                                )
                    ##################################################################################
                    elif not histo.no_weights and not self.isMC:   #DATA
                        # Broadcast and mask the weight (using the cached value if possible)
                        weight_data = weights[category]["nominal"]
                        # Fold in the by-subsample data weight (ones if none configured).
                        weight_sub = (
                            weights_sub[subsample][category]["nominal"]
                            if self.has_subsamples else 1.
                        )
                        weight_data = self.mask_and_broadcast_weight(
                            weight_cache_cat,
                            subsample,
                            "nominal",
                            (weight_data * weight_sub) if self.has_subsamples else weight_data,
                            mask,
                            data_structure,
                        )
                        if custom_weight != None and name in custom_weight:
                            weight_data = weight_data * self.mask_and_broadcast_weight(
                                f"{category}::customW::{name}",
                                subsample,
                                "nominal",
                                custom_weight[
                                    name
                                ],  # passing the custom weight to be masked and broadcasted
                                mask,
                                data_structure,
                            )

                        # Then we apply the notnone mask
                        weight_data = weight_data[ak.to_numpy(all_axes_isnotnone)]
                        # Fill the histogram
                        try:
                            # Data histograms don't have variations but now can be weighted
                            self.histograms[subsample][name].hist_obj.fill(
                                cat=category,
                                weight=weight_data,
                                **{**fill_categorical, **fill_numeric_masked},
                            )
                        except Exception as e:
                            raise Exception(
                                f"Cannot fill histogram for Data: {name}, {histo} {e}"
                            )

                    ######################################################
                    elif (
                        histo.no_weights and self.isMC
                    ):  # NO Weights modifier for the histogram
                        try:
                            self.histograms[subsample][name].hist_obj.fill(
                                cat=category,
                                variation="nominal",
                                **{**fill_categorical, **fill_numeric_masked},
                            )
                        except Exception as e:
                            raise Exception(
                                f"Cannot fill histogram: {name}, {histo} {e}"
                            )

                    elif histo.no_weights and not self.isMC:
                        # Fill histograms for Data
                        try:
                            self.histograms[subsample][name].hist_obj.fill(
                                cat=category,
                                **{**fill_categorical, **fill_numeric_masked},
                            )
                        except Exception as e:
                            raise Exception(
                                f"Cannot fill histogram: {name}, {histo} {e}"
                            )
                    else:
                        raise Exception(
                            f"Cannot fill histogram: {name}, {histo}, not implemented combination of options"
                        )


        ###################
        # Utilities to handle the Weights cache

    @weights_cache
    def mask_and_broadcast_weight(self, weight, mask, data_structure):
        '''
        The function mask the weights and broadcast them to the correct dimension.
        The `data_structure` input is an array of 1-value with the structure of the data ALREADY masked.
        We need instead to mask the weight value and broadcast it.

        We need to handle different cases:
        - Mask dimension=1 (mask on events):
           If the data_structure.dim = 2 it means that we want to plot a collection
           - we mask the weights by events (data is already masked)
           - broadcast weight to the collection by multiplying to the datastructure (1-like array)
           - flatten the final weight
           If the data_structure.dim = 1:
           - We just mask the weight by event

        - Mask dimension=2 (mask on the collection)
          It means that we are masking the collection, not the events.
          - First we broadcast the weight to the structure of the mask
          - Then we apply the mask
          - Then we flatten the weight

        '''    
        if mask.ndim == 1 and not (data_structure is None) and data_structure.ndim == 2:
            # If the mask has dim =1 and the data dim =2
            # we need to mask the weight on dim=1, then to broadcast
            # on the data_structure -> then flatten
            allow_missing = False
            if ak.sum(ak.is_none(data_structure, axis=-1)) > 0:
                data_structure = ak.fill_none(data_structure, 0.)

            return ak.to_numpy(
                ak.flatten(data_structure * (weight[mask])), allow_missing=False
            )

        elif mask.ndim == 2:
            # First we broadcast the weight then we mask
            # if the mask is ndim==2 also the data is ndim==2.
            # The weights are broadcasted at collection level, then masked, then flattened.
            return ak.to_numpy(
                ak.flatten((ak.ones_like(mask) * weight)[mask]), allow_missing=False
            )
        else:
            return ak.to_numpy(weight[mask], allow_missing=False)



