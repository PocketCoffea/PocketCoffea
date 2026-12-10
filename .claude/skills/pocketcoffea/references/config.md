# Writing a PocketCoffea analysis config

Read this reference when you write or change a PocketCoffea analysis config: datasets and subsamples,
parameters, skim/preselection/category cuts, weights, systematic variations, histograms, columns, calibrators or
NanoAOD skims.

Doc pages are in `docs/` of a PocketCoffea clone and at <https://pocketcoffea.readthedocs.io>; source paths are
relative to the PocketCoffea repository root.

Full docs: `docs/configuration.md` (all Configurator keys), `docs/recipes.md` (HOW-TOs), `docs/parameters.md`,
`docs/datasets.md`, `docs/concepts.md`. Working examples: `tests/test_full_configs/*/config.py`.

## Contents

1. Skeleton
2. Datasets and subsamples
3. Parameters (OmegaConf)
4. Cuts: skim, preselection, categories
5. Weights
6. Variations (systematics)
7. Histograms (HistConf / Axis)
8. Columns (ColOut)
9. Calibrators
10. Skimming to NanoAOD
11. Checklist

## 1. Skeleton

```python
import os
import cloudpickle
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.lib.cut_definition import Cut
from pocket_coffea.lib.cut_functions import (
    get_nObj_min, get_nObj_eq, get_HLTsel, get_nPVgood, goldenJson, eventFlags,
    get_nBtagEq, get_nBtagMin,
)
from pocket_coffea.parameters.cuts import passthrough
from pocket_coffea.parameters.histograms import *          # HistConf, Axis, jet_hists, count_hist, ...
from pocket_coffea.lib.columns_manager import ColOut
from pocket_coffea.lib.categorization import StandardSelection, CartesianSelection, MultiCut
from pocket_coffea.lib.weights.common import common_weights
from pocket_coffea.lib.calibrators.common import default_calibrators_sequence
from pocket_coffea.parameters import defaults

import workflow, custom_cut_functions
from workflow import MyProcessor
from custom_cut_functions import *
cloudpickle.register_pickle_by_value(workflow)              # needed for dask/condor workers
cloudpickle.register_pickle_by_value(custom_cut_functions)

localdir = os.path.dirname(os.path.abspath(__file__))

default_parameters = defaults.get_default_parameters()
defaults.register_configuration_dir("config_dir", localdir + "/params")
parameters = defaults.merge_parameters_from_files(
    default_parameters,
    f"{localdir}/params/object_preselection.yaml",
    f"{localdir}/params/triggers.yaml",
    update=True,
)

cfg = Configurator(
    parameters=parameters,
    datasets={
        "jsons": [f"{localdir}/datasets/signal.json", f"{localdir}/datasets/data.json"],
        "filter": {"samples": ["ttHTobb", "DATA_SingleMuon"], "samples_exclude": [], "year": ["2022_preEE"]},
        "subsamples": {},
    },
    workflow=MyProcessor,
    workflow_options={},
    skim=[get_nPVgood(1), eventFlags, goldenJson, get_HLTsel()],
    preselections=[semilep_presel],
    categories={
        "baseline": [passthrough],
        "1b": [get_nBtagEq(1, coll="BJetGood")],
        "2b": [get_nBtagMin(2, coll="BJetGood")],
    },
    weights_classes=common_weights,
    weights={
        "common": {
            "inclusive": ["genWeight", "lumi", "XS", "pileup", "sf_mu_id", "sf_mu_iso", "sf_btag"],
            "bycategory": {},
        },
        "bysample": {},
    },
    calibrators=default_calibrators_sequence,
    variations={
        "weights": {"common": {"inclusive": ["pileup", "sf_mu_id", "sf_mu_iso", "sf_btag"], "bycategory": {}}},
        "shape": {"common": {"inclusive": ["jet_calibration", "met_type1_calibration"]}},
    },
    variables={
        **jet_hists(coll="JetGood", pos=0),
        **count_hist(coll="JetGood", bins=10, start=0, stop=10),
        "HT": HistConf([Axis(coll="events", field="HT", bins=50, start=0, stop=2000, label="$H_T$ [GeV]")]),
    },
    columns={},
)
```

Notes:

- `weights` / `variations` / `columns` all use the same tree: `common.inclusive`, `common.bycategory.<cat>`,
  `bysample.<sample>.inclusive`, `bysample.<sample>.bycategory.<cat>`. Effects add up along the tree.
- Data gets no MC weights automatically (genWeight, lumi, XS, SFs are MC-only); weights listed for data-driven use
  can be applied to data too (see `tests/test_full_configs/test_custom_weights/config_weights_data.py`).
- `variations["shape"]` lists **calibrator names** (the `name` attribute of a calibrator class), not individual
  sources. See section 6.

## 2. Datasets and subsamples

Dataset _definition_ file (input to `build-datasets`), one entry per dataset label:

```json
{
  "TTToSemiLeptonic_2018": {
    "sample": "TTToSemiLeptonic",
    "json_output": "datasets/TTToSemiLeptonic.json",
    "files": [
      {
        "das_names": ["/TTToSemiLeptonic_.../NANOAODSIM"],
        "metadata": { "year": "2018", "isMC": true, "xsec": 365.34 }
      }
    ]
  },
  "DATA_SingleMuon": {
    "sample": "DATA_SingleMuon",
    "json_output": "datasets/DATA_SingleMuon.json",
    "files": [
      {
        "das_names": ["/SingleMuon/Run2018A-.../NANOAOD"],
        "metadata": {
          "year": "2018",
          "isMC": false,
          "primaryDataset": "SingleMuon",
          "era": "A"
        }
      }
    ]
  }
}
```

- Build file lists: `pocket-coffea build-datasets --cfg datasets/dataset_definitions.json -o` (needs grid proxy;
  `-rs 'T[123]_(CH|IT|DE|FR)_\w+'` to choose sites, `-ir` to fall back to the redirector). Interactive search:
  `pocket-coffea dataset-discovery-cli`. Local files: see `docs/datasets.md` "Building datasets from local files".
- Without DAS (CMS Open Data, local files) write the _built_ fileset JSON yourself; this is what `datasets["jsons"]`
  reads (tested with 2016 UL Open Data):

  ```json
  {
    "DYJetsToLL_M-50_2016_PostVFP": {
      "files": [
        "root://eospublic.cern.ch//eos/opendata/cms/mc/RunIISummer20UL16NanoAODv9/.../6C3C...root"
      ],
      "metadata": {
        "sample": "DYJetsToLL",
        "year": "2016_PostVFP",
        "isMC": "True",
        "xsec": 6077.22,
        "nevents": 2857158,
        "size": 0
      }
    },
    "DATA_SingleMuon_2016_PostVFP_EraG": {
      "files": [
        "root://eospublic.cern.ch//eos/opendata/cms/Run2016G/SingleMuon/.../0A42...root"
      ],
      "metadata": {
        "sample": "DATA_SingleMuon",
        "year": "2016_PostVFP",
        "isMC": "False",
        "primaryDataset": "SingleMuon",
        "era": "G",
        "nevents": 9457915,
        "size": 0
      }
    }
  }
  ```

  Do not put a `dataset` key in `metadata` (coffea sets it). `nevents` (sum over the files) is needed by the
  condor job splitting. Write `isMC` as the string `"True"`/`"False"`, as `build-datasets` does.

- `sample` groups datasets (e.g. all eras of a PD, all years of a process). `primaryDataset` drives `get_HLTsel` on data.
- `datasets["jsons"]` takes the _built_ JSON files (`*_redirector.json` or site-specific).
- **Subsamples** split one sample by cuts at dataset level -> output keys `<sample>__<name>`:

```python
"subsamples": {
    "TTToSemiLeptonic": {
        "tt+B":    [ttB_cut],
        "tt+LF":   [ttLF_cut],
    }
}
```

Subsamples may overlap or not cover everything. Address them in `bysample` with the full name `TTToSemiLeptonic__tt+B`.

- Data PD cross-cleaning (avoid double counting events in two PDs): one subsample per PD with
  `get_HLTsel(primaryDatasets=[...], invert=True)` vetoes; see `docs/recipes.md` "Primary dataset cross-cleaning".

## 3. Parameters (OmegaConf)

- Defaults: `pocket_coffea/parameters/*.yaml` (lumi, pileup, btagging, jets_calibration, lepton_scale_factors,
  event_flags, plotting_style, ...). Merge user YAMLs with `defaults.merge_parameters_from_files(..., update=True)`.
- Typical user YAMLs: `object_preselection.yaml` (per object; for `Muon`: `pt`, `eta`, `iso` = cut on
  `pfRelIso04_all`, `id` = name of a boolean ID branch such as `tightId`; used by `lepton_selection`/`jet_selection`),
  `triggers.yaml` (`HLT_triggers: {year: {PD: [paths without HLT_ prefix]}}`), custom SF files.
- `register_configuration_dir("config_dir", localdir + "/params")` enables `${config_dir:}/file.json` in YAML.
- Resolvers and cross references (`${default_jets_calibration}`, custom resolvers): `docs/parameters.md`.
- In code, params are an OmegaConf DictConfig: `self.params.object_preselection.Jet.pt`, `params["btagging"]["working_point"][year]`.
- Debug: `pocket-coffea print-parameters --cfg config.py [-k key.subkey]`. The run also dumps `parameters_dump.yaml` in the output dir.

## 4. Cuts

A `Cut(name, params, function)`. The processor calls
`function(events, params=cut.params, processor_params=<full OmegaConf params>, year=..., sample=..., isMC=..., ...)`
and expects a boolean array with one entry per event. Always accept `**kwargs`, because the set of keyword arguments
passed can grow.

```python
def semilep_f(events, params, **kwargs):
    return (events.nLeptonGood == 1) & (events.nJetGood >= params["njet"]) & (events.MET.pt > params["met"])

semilep_presel = Cut(name="semilep", params={"njet": 4, "met": 20.}, function=semilep_f)

def get_semilep(njet, met=20.):                    # factory: thresholds go into the name
    return Cut(name=f"semilep_{njet}j", params={"njet": njet, "met": met}, function=semilep_f)
```

Built-in factories (`pocket_coffea/lib/cut_functions.py`): `get_nObj_min/eq/less(N, minpt, coll)`,
`get_nBtagMin/Eq(N, minpt, coll, wp)`, `get_nElectron`, `get_nMuon`, `get_nPVgood`, `get_HLTsel(primaryDatasets, invert)`,
`get_HLTsel_custom([...])`, `get_L1sel`, `get_JetVetoMap`, plus `eventFlags`, `goldenJson`, `passthrough`.

Categories:

- dict or `StandardSelection({...})`: each key is AND of its cuts.
- `CartesianSelection(multicuts=[MultiCut(name, cuts, cuts_names), ...], common_cats={...})`: product categories named
  `"<a>_<b>"`; use it for Njet x Nb grids (memory efficient, no 64-category limit).
- Variables used by cuts but not in NanoAOD: compute them in `define_common_variables_before_presel` (for preselection)
  or `..._after_presel` (for categories only).

## 5. Weights

Built-in (`common_weights`): `genWeight`, `lumi`, `XS`, `pileup`, `sf_ele_reco`, `sf_ele_id`, `sf_mu_id`, `sf_mu_iso`,
`sf_mu_trigger`, `sf_btag`, `sf_btag_calib`, `sf_jet_puId`, ... (see `pocket_coffea/lib/weights/common/`).
Unknown weight names fail at config load time, which is good.

Quick custom weight:

```python
import numpy as np
from pocket_coffea.lib.weights.weights import WeightLambda

my_sf = WeightLambda.wrap_func(
    name="my_sf",
    function=lambda params, metadata, events, size, shape_variations: (
        np.ones(size) * 1.1, np.ones(size) * 1.2, np.ones(size) * 1.0),   # nominal, up, down
    has_variations=True,
)
# weights_classes = common_weights + [my_sf]
```

Multiple named variations: return `(nominal, [names], [ups], [downs])` and pass `variations=[names]`.
For a full class (`WeightWrapper` subclass) see `references/extending.md`.

## 6. Variations

```python
variations={
    "weights": {
        "common": {"inclusive": ["pileup", "sf_btag"], "bycategory": {"2b": ["sf_mu_trigger"]}},
        "bysample": {"ttHTobb": {"inclusive": ["my_sf"]}},
    },
    "shape": {
        "common": {"inclusive": ["jet_calibration", "met_type1_calibration"]},
        "bysample": {"TTToSemiLeptonic__tt+B": {"inclusive": ["electron_scale_and_smearing"]}},
    },
}
```

- **Shape entries are calibrator names**: `jet_calibration` (JetsCalibrator), `met_type1_calibration` (METCalibrator),
  `electron_scale_and_smearing` (ElectronsScaleCalibrator), `muons_scale_and_resolution` (MuonsCalibrator),
  `HEM2018` (HEM2018Calibrator), `msoftdrop_calibration` (JetsSoftdropMassCalibrator). Unknown names fail at load time
  and print the available list. Some older docs show `"JESTotal"`/`"JER"` here: that is outdated.
- Which JES/JER sources a calibrator produces is set in parameters, e.g.
  `parameters.jets_calibration.variations = {"AK4PFchs": {"2018": ["JES_Total", "JER"]}}`
  (defaults in `pocket_coffea/parameters/jets_calibration.yaml`).
- Data samples get no variations at all (only `nominal`); do not list data samples in `variations[...]["bysample"]`.
- Histogram `variation` axis gets `nominal`, `<weight>Up/Down`, and calibrator variations such as
  `AK4PFchs_JES_TotalUp`, `AK4PFchs_JERDown` (jet type prefix + source).
- Each shape variation re-runs everything after the skim: cost grows linearly. Use `HistConf(only_variations=[...])`
  or `variations=False` on heavy histograms.

## 7. Histograms

`HistConf(axes=[Axis(...), ...], ...)` - any number of axes.

- `Axis(field, label, bins, start, stop, coll="events", pos=None, type="regular"|"variable"|"int"|"intcat"|"strcat", ...)`.
  `coll="events"` for event-level fields (e.g. `Axis(coll="events", field="nJetGood")`, or `coll="MET", field="pt"`).
  `pos=0` = leading object (None-padded if missing); `pos=None` = all objects flattened.
  Variable binning: `type="variable", bins=[0, 30, 60, 120, 300]`.
- `HistConf` options: `only_categories`, `exclude_categories`, `only_samples`, `exclude_samples`, `variations`,
  `only_variations`, `no_weights`, `storage`.
- Factories return dicts, unpack them: `**jet_hists(coll="JetGood", pos=0)`, `**ele_hists()`, `**muon_hists()`,
  `**met_hists()`, `**count_hist(coll="BJetGood", bins=6, start=0, stop=6)`.
- Objects with multiple axes on the same collection must have matching jagged structure.

## 8. Columns

```python
columns={
    "common": {"inclusive": [ColOut("JetGood", ["pt", "eta", "btagPNetB"], pos_end=6)]},
    "bysample": {"ttHTobb": {"bycategory": {"2b": [ColOut("LeptonGood", ["pt", "eta"])]}}},
}
```

- Output also has `weight` (and `weight_variation_*` for MC) per category.
- Large outputs: dump per chunk to parquet with `workflow_options={"dump_columns_as_arrays_per_chunk": "root://eosuser.cern.ch//eos/user/..."}`
  (see `docs/configuration.md` "Exporting chunks in separate files").

## 9. Calibrators

`default_calibrators_sequence` (in `pocket_coffea/lib/calibrators/common/common.py`) is
`[JetsCalibrator, HEM2018Calibrator, ElectronsScaleCalibrator, MuonsCalibrator, METCalibrator]`. Import single classes
from `pocket_coffea.lib.calibrators.common` (or `.common.common` for `HEM2018Calibrator`, `JetsSoftdropMassCalibrator`);
the Run2 Rochester muon calibrator is in `pocket_coffea/lib/calibrators/legacy/`. Keep `METCalibrator` after the
jet calibrator. Pass `calibrators=[]` for no corrections.
Behavior is controlled by parameters (`jets_calibration`, `met_calibration`, ...). Run3 jet mitigations,
pt regression, JEC by level: `docs/calibrators.md` and `docs/recipes.md` "Jet calibration configuration".

## 10. Skimming to NanoAOD

Pass `save_skimmed_files="root://eosuser.cern.ch//eos/user/x/xxx/skim/"` to the `Configurator` (a top-level argument,
not a workflow option). The run writes one ROOT file per chunk after the skim and stops. `workflow_options`:
`skim_mode` (`"skim"` default, or `"presel_any_variation"` = keep events passing preselection in any active
variation), `skim_skip_existing: True` to resubmit only missing chunks. Then `hadd-skimmed-files` and rebuild the datasets from `skimming_dataset_definition.json`.
Details: `docs/configuration.md` "Save skimmed NanoAOD" and `docs/recipes.md` "Skimming events".

## 11. Checklist before running

- [ ] Every cut in `skim` uses only raw NanoAOD branches.
- [ ] Every collection used in cuts/histograms is created in the workflow (`JetGood`, `BJetGood`, `LeptonGood`, `n*`).
- [ ] Every weight in `variations.weights` is also in `weights`; every shape variation comes from a configured calibrator.
- [ ] Local modules registered with cloudpickle; file paths absolute.
- [ ] Sample names in `filter`, `bysample`, `subsamples` match the dataset JSON `sample` field (subsamples with `__`).
- [ ] Run `--test` first and look at `cutflow` in the output.
