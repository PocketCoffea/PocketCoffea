# Extending PocketCoffea: workflows, cuts, weights, calibrators, framework code

Read this reference when you write a custom workflow (processor), a cut function, a weight class or a calibrator,
or when you change the PocketCoffea framework itself and its tests.

Doc pages are in `docs/` of a PocketCoffea clone and at <https://pocketcoffea.readthedocs.io>; source paths are
relative to the PocketCoffea repository root.

Full docs: `docs/concepts.md` (base workflow), `docs/calibrators.md`, `docs/recipes.md` (custom weight, promptMVA,
jet regression, onnxruntime executor). Source: `pocket_coffea/workflows/base.py` (read `process()` from line ~800
for the exact order of hooks).

## Contents

1. Custom workflow (processor)
2. Hook reference
3. Object helpers
4. Custom weights (WeightWrapper)
5. Custom calibrators
6. Changing the framework core
7. Tests

## 1. Custom workflow

Subclass `BaseProcessorABC`. Only `apply_object_preselection` and `count_objects` are abstract.

```python
import awkward as ak
from pocket_coffea.workflows.base import BaseProcessorABC
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.lib.objects import lepton_selection, jet_selection, btagging

class MyProcessor(BaseProcessorABC):
    def __init__(self, cfg: Configurator):
        super().__init__(cfg)

    def apply_object_preselection(self, variation):
        self.events["MuonGood"] = lepton_selection(self.events, "Muon", self.params)
        self.events["ElectronGood"] = lepton_selection(self.events, "Electron", self.params)
        leptons = ak.with_name(
            ak.concatenate((self.events.MuonGood, self.events.ElectronGood), axis=1),
            name="PtEtaPhiMCandidate",
        )
        self.events["LeptonGood"] = leptons[ak.argsort(leptons.pt, ascending=False)]
        self.events["JetGood"], self.jetGoodMask = jet_selection(
            self.events, "Jet", self.params, self._year, leptons_collection="LeptonGood"
        )
        self.events["BJetGood"] = btagging(
            self.events["JetGood"],
            self.params.btagging.working_point[self._year],
            wp=self.params.object_preselection.Jet["btag"]["wp"],
        )

    def count_objects(self, variation):
        for coll in ["MuonGood", "ElectronGood", "LeptonGood", "JetGood", "BJetGood"]:
            self.events[f"n{coll}"] = ak.num(self.events[coll])

    def define_common_variables_before_presel(self, variation):
        self.events["JetGood_Ht"] = ak.sum(abs(self.events.JetGood.pt), axis=1)
```

Useful attributes: `self.events` (awkward NanoEvents, replace or add fields with `self.events["X"] = ...`),
`self.params` (OmegaConf), `self._year`, `self._sample`, `self._dataset`, `self._isMC`, `self._era`,
`self._nano_version`, `self.events_metadata`, `self.workflow_options`, `self.output` (accumulator dict; you may add keys).

Rules:

- `count_objects` must create `n<Collection>` for collections used by count-based cuts and some weights
  (`sf_btag` reads `events[f"n{jet_coll}"]`).
- Everything inside the variation loop runs once per shape variation. Put expensive things that do not depend on the
  variation in `process_extra_after_skim`, and things that need only preselected events after the preselection.
- Do not read `self.events.metadata[...]`; use `self.events_metadata` (or the `self._year`, ... attributes).
- Read options with `self.workflow_options.get("my_flag", default)` so old configs keep working.
- Register the workflow module with `cloudpickle.register_pickle_by_value` in the config.
- Existing subclasses to copy from: `workflows/tthbb_base_processor.py`, `workflows/semileptonic_triggerSF.py`,
  `workflows/genweights.py`, `tests/test_full_configs/*/workflow.py`.

## 2. Hook reference (order inside `process()`)

| Hook                                                                                          | When                                         |
| --------------------------------------------------------------------------------------------- | -------------------------------------------- |
| `load_metadata_extra()`                                                                       | after metadata is loaded                     |
| `process_extra_before_skim()`                                                                 | before skim cuts                             |
| `process_extra_after_skim()`                                                                  | after skim (and skim export)                 |
| `process_extra_after_calibrators(variation)`                                                  | per variation, after corrections             |
| `apply_object_preselection(variation)` _(abstract)_                                           | per variation                                |
| `count_objects(variation)` _(abstract)_                                                       | per variation                                |
| `define_common_variables_before_presel(variation)`                                            | variables needed by preselection cuts        |
| `process_extra_before_presel(variation)`                                                      |                                              |
| preselection (`cfg.preselections`)                                                            | events removed                               |
| `process_extra_after_presel(variation)`                                                       | e.g. MVA evaluation on fewer events          |
| `define_common_variables_after_presel(variation)`                                             | variables for categories / histograms        |
| categories, `compute_weights_extra(variation)`                                                |                                              |
| `define_custom_axes_extra()`, `define_histograms_extra()`, `fill_histograms_extra(variation)` | custom histogram handling                    |
| `define_column_accumulators_extra()`, `fill_column_accumulators_extra(variation)`             | custom columns                               |
| `postprocess(accumulator)`                                                                    | after all chunks; call `super().postprocess` |

## 3. Object helpers

`pocket_coffea/lib/objects.py` re-exports from `leptons.py`, `jets.py`:
`lepton_selection(events, "Muon"|"Electron", params)`, `lepton_selection_promptMVA`, `jet_selection(events, "Jet"|"FatJet", params, year, leptons_collection, jet_tagger)`,
`btagging(jets, btag_wp_params, wp, veto=False)`, `get_btag_working_point`, `get_dilepton`, `get_dijet`, `met_xy_correction`.
Selections read thresholds from `params.object_preselection.<Object>`. Also: `lib/deltaR_matching.py`,
`lib/parton_provenance.py`, `lib/reconstruction.py`, `lib/xgboost_evaluator.py`, `lib/delayed_eval.py` (lazy variables).

## 4. Custom weights

For simple cases use `WeightLambda.wrap_func` (see `references/config.md`). Full class:

```python
import numpy as np
from pocket_coffea.lib.weights.weights import WeightWrapper, WeightData, WeightDataMultiVariation

class TopPtReweight(WeightWrapper):
    name = "top_pt_reweight"     # string used in the config; must be unique (metaclass checks it)
    has_variations = True
    isMC_only = True             # default True: set False for data-driven weights applied to data

    def __init__(self, params, metadata):
        super().__init__(params, metadata)
        self.cfg = params.top_pt_reweight          # read from user YAML
        self._variations = []                       # empty + has_variations -> one "<name>Up/Down"

    def compute(self, events, size, shape_variation):
        if shape_variation == "nominal":
            nom = my_function(events, self.cfg)
            return WeightData(name=self.name, nominal=nom, up=nom**2, down=np.ones(size))
        return WeightData(name=self.name, nominal=my_function(events, self.cfg))
```

- Return `WeightDataMultiVariation(name, nominal, variations=[...], up=[...], down=[...])` for several named sources
  (set `self._variations` to the same list in `__init__`; it may depend on `metadata["year"]`).
- Only the nominal shape variation needs up/down arrays; for other shape variations return nominal only.
- Add the class to `weights_classes=common_weights + [TopPtReweight]`.
- Built-in weights to copy from: `pocket_coffea/lib/weights/common/common.py`, `weights_run3.py`, `weights_run2_UL.py`.
  Correction evaluation code lives in `lib/scale_factors.py` (correctionlib).

## 5. Custom calibrators

```python
from pocket_coffea.lib.calibrators.calibrator import Calibrator

class MyCalibrator(Calibrator):
    name = "my_calibrator"                       # name used in variations["shape"]
    has_variations = True
    isMC_only = False
    calibrated_collections = ["MyObject.pt"]    # "Collection.field" that it changes

    def __init__(self, params, metadata, do_variations=True, **kwargs):
        super().__init__(params, metadata, do_variations, **kwargs)

    def initialize(self, events):
        # once per chunk: load corrections, set self._variations (both Up and Down, explicitly)
        self._variations = ["my_scaleUp", "my_scaleDown"] if self.isMC else []

    def calibrate(self, events, orig_colls, variation, already_applied_calibrators=None):
        pt = events["MyObject"].pt * 1.0
        if variation == "my_scaleUp":
            pt = pt * 1.02
        elif variation == "my_scaleDown":
            pt = pt * 0.98
        return {"MyObject.pt": pt}
```

- Return only the changed fields; the `CalibratorsManager` replaces them and restores originals between variations.
- Use `already_applied_calibrators` and `orig_colls` when you depend on another calibrator (MET after jets).
- Add the class to the `calibrators=[...]` list in the right order. Details: `docs/calibrators.md`.

## 6. Changing the framework core

Inside a PocketCoffea clone, read its `CLAUDE.md` first: it has internal notes on manual-job executors, metadata resolution, hadd checks,
datacard rateParam handling and shape manipulation helpers.

- Develop inside the PocketCoffea image with `export PYTHONPATH=<clone root>` (no venv; see `references/running.md`
  section 1), or in your own environment with `pip install -e .[dev,test,docs]`. Pre-commit runs black, flake8, isort, pyupgrade, mypy,
  codespell; a local `disallow-caps` hook rejects wrong capitalization of names such as NumPy, GitHub and pytest
  (the exact list is in `.pre-commit-config.yaml`).
- New CLI command: implement a `click` command in `pocket_coffea/scripts/`, register it in `pocket_coffea/__main__.py`
  (`cli.add_command`) and, if it needs its own executable, in `pyproject.toml` `[project.scripts]`.
- New executor/site: one module in `pocket_coffea/executors/` with an `ExecutorFactory`; defaults in
  `parameters/executor_options_defaults.yaml`. Manual-job (condor) executors subclass `ExecutorFactoryManualABC`
  in `executors_manual_jobs.py`; `+JobFlavour` logic stays in `executors_lxplus.py`.
- New default parameters: YAML in `pocket_coffea/parameters/` and load it in `parameters/defaults.py`.
- Keep backward compatibility of config keys: users run old configs. Use `.get(key, default)` for new options.
- Document user-visible changes in `docs/*.md` (Sphinx/MyST) and `docs/changelog.md`.

## 7. Tests

- Unit tests: `pytest tests/test_<area>.py -x` (`test_calibrators.py`, `test_categorization.py`, `test_cut_functions.py`,
  `test_hlt_cut.py`, `test_runner.py`, `test_weights/`, `test_manual_jobs_splitting.py`, `test_stat_datacards.py`, ...).
- Full-config tests: `tests/test_full_configs/<name>/config.py` run with the iterative executor and compare to a
  reference `.coffea` (`reference_commit` in `test_full_configs.py`; helpers `compare_outputs`, `compare_totalweight`
  in `tests/utils.py`). They need xrootd/EOS (grid proxy). Update the reference only for intentional behavior changes,
  and say so in the commit.
- Code that calls external services (Rucio, DAS, xrootd, HTCondor): put the network call in a small function and
  monkeypatch that function in tests; lazy-import the heavy dependency inside it so the module imports on bare CI.
- CI runs on the GitLab mirror (`gitlab.cern.ch/cms-analysis/general/PocketCoffea`) in image
  `gitlab-registry.cern.ch/cms-analysis/general/pocketcoffea:lxplus-el9-*`.
