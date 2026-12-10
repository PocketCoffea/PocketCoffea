---
name: pocketcoffea
description: >-
  Use when writing or changing a PocketCoffea analysis (a config.py that builds
  a Configurator with skim, preselections, categories, weights, variations,
  HistConf/Axis histograms, ColOut columns, subsamples, dataset JSONs and
  OmegaConf parameters), writing a workflow that subclasses BaseProcessorABC,
  a Cut function, a WeightWrapper/WeightLambda weight or a Calibrator, or
  changing the PocketCoffea framework itself. Also when running or
  post-processing with pocket-coffea run / runner, executors such as
  condor@lxplus or dask@lxplus, check-jobs, merge-outputs, make-plots,
  hadd-skimmed-files or the Combine datacard tools, when reading .coffea
  outputs, or when a PocketCoffea run fails: a collection is missing in skim
  cuts, "variation not available", workers cannot import a local module,
  shape systematics are missing, data histograms have no Up/Down templates,
  failed condor jobs with XRootD "Operation expired", or merged histograms are
  scaled twice.
metadata:
  summary: Write, extend, run and debug PocketCoffea (coffea-based CMS NanoAOD) analyses
---

# PocketCoffea

## Overview

[PocketCoffea](https://github.com/PocketCoffea/PocketCoffea) is a configuration layer for CMS NanoAOD analyses on top
of coffea 0.7 (awkward arrays, NanoEvents, `hist`). An analysis is **a Python config file that builds a
`Configurator` called `cfg`**, plus usually a small workflow class that subclasses `BaseProcessorABC`. Most behavior
is declared, not coded. Kinematics are in GeV (NanoAOD).

Checked against the PocketCoffea source at version 0.9.13 (git `e1d4b551`, Dec 2026): the API names, options and CLI
flags in this skill and its references were compared with the code. The local, `futures` and `condor@lxplus` workflow
(run, `check-jobs`, `merge-outputs -jc`, `make-plots`) was run end to end on lxplus with the `lxplus-el9-latest`
image on 2016 CMS Open Data (`validation/pocketcoffea` in the marketplace repository).

Inside a PocketCoffea clone, the docs are in `docs/*.md`, working example configs in `tests/test_full_configs/*/`
(they run in CI, so they match the current API), and framework-internal notes in its `CLAUDE.md`. Read the matching
doc section before you write non-trivial code instead of guessing an API. When docs and code disagree, the code is
right: some doc pages still show old names.

## When to Use

- Start a new analysis or change an existing config (cuts, categories, weights, systematics, histograms, columns).
- Write custom processors, cut functions, weights, calibrators, or change the framework core and its tests.
- Run locally or on a cluster, babysit HTCondor manual jobs, merge outputs, plot, build Combine datacards.
- Debug a failing PocketCoffea run or a strange output (empty categories, missing variations, wrong normalization).

Before you write a config, find out: years/eras, MC samples and data primary datasets, object selection, triggers,
categories, systematics, and the output (histograms, columns or a NanoAOD skim).

## Key Concepts

Per chunk, `BaseProcessorABC.process()` (`pocket_coffea/workflows/base.py`) does:

1. `load_metadata`: year, sample, isMC, era, nano_version, xsec from `self.events_metadata`.
2. **Skim**: `cfg.skim` cuts on **raw NanoAOD** (no corrections yet): triggers, MET filters, golden JSON, nPV.
   Optional: save the skimmed NanoAOD and stop.
3. **Calibration loop**: for each shape variation the `CalibratorsManager` applies object corrections, then
   `apply_object_preselection` -> `count_objects` -> `define_common_variables_before_presel` ->
   **preselection** (`cfg.preselections`, removes events) -> `define_common_variables_after_presel` ->
   **categories** (masks only) -> weights -> fill histograms and columns.
4. `postprocess`: MC scaled by `1/sum_genweights`; outputs `variables`, `columns`, `cutflow`, `sumw`, `datasets_metadata`.

| Level        | Runs on                                   | Removes events | Typical content                                    |
| ------------ | ----------------------------------------- | -------------- | -------------------------------------------------- |
| skim         | raw NanoAOD, once                         | yes            | HLT, MET filters, golden JSON, loose object counts |
| preselection | corrected, cleaned objects, per variation | yes            | `>= 2 JetGood`, dilepton, jet veto map             |
| categories   | per variation                             | no (masks)     | b-tag bins, channels, signal/control regions       |

`weights`, `variations` and `columns` use one tree: `common.inclusive`, `common.bycategory.<cat>`,
`bysample.<sample>.inclusive`, `bysample.<sample>.bycategory.<cat>`. Subsamples split a sample by cuts into
`<sample>__<name>` outputs.

## Canonical Patterns

Start from a template: `pocket-coffea make-config -o <dir>` writes `config.py`, `workflow.py`,
`custom_cut_functions.py`, `params/` and a dataset definition. A small complete example is
`tests/test_full_configs/test_new_weights/` in the PocketCoffea repository. Core of a config:

```python
import os, cloudpickle
from pocket_coffea.utils.configurator import Configurator
from pocket_coffea.lib.cut_functions import get_nPVgood, goldenJson, eventFlags, get_HLTsel, get_nBtagEq
from pocket_coffea.parameters.cuts import passthrough
from pocket_coffea.parameters.histograms import *
from pocket_coffea.lib.weights.common import common_weights
from pocket_coffea.lib.calibrators.common import JetsCalibrator, METCalibrator
from pocket_coffea.parameters import defaults
import workflow, custom_cut_functions
from workflow import MyProcessor
from custom_cut_functions import dilepton_presel
cloudpickle.register_pickle_by_value(workflow)          # workers must be able to unpickle local modules
cloudpickle.register_pickle_by_value(custom_cut_functions)

localdir = os.path.dirname(os.path.abspath(__file__))
parameters = defaults.merge_parameters_from_files(
    defaults.get_default_parameters(), f"{localdir}/params/object_preselection.yaml", update=True)

cfg = Configurator(
    parameters=parameters,
    datasets={"jsons": [f"{localdir}/datasets/mc.json"],
              "filter": {"samples": ["TTTo2L2Nu"], "samples_exclude": [], "year": ["2022_postEE"]}},
    workflow=MyProcessor,
    skim=[get_nPVgood(1), eventFlags, goldenJson, get_HLTsel()],
    preselections=[dilepton_presel],
    categories={"baseline": [passthrough], "1b": [get_nBtagEq(1, coll="BJetGood")]},
    weights_classes=common_weights,
    weights={"common": {"inclusive": ["genWeight", "lumi", "XS", "pileup", "sf_btag"]}},
    calibrators=[JetsCalibrator, METCalibrator],
    variations={"weights": {"common": {"inclusive": ["pileup", "sf_btag"]}},
                "shape": {"common": {"inclusive": ["jet_calibration", "met_type1_calibration"]}}},
    variables={**count_hist(coll="JetGood", bins=8, start=0, stop=8), **jet_hists(coll="JetGood", pos=0)},
)
```

Test and inspect:

```bash
pocket-coffea run --cfg config.py -o out_test --test -lc 1      # iterative, 2 files per dataset, 1 chunk
pocket-coffea print-parameters --cfg config.py                  # merged OmegaConf parameter tree
python -c 'from coffea.util import load; o = load("out_test/output_all.coffea"); print(o["cutflow"])'
pytest tests/test_categorization.py -x                          # framework unit tests (no grid proxy)
export PYTHONPATH=<PocketCoffea clone>                          # in the image: use the clone, no venv needed
```

Run inside the PocketCoffea image, preferably `.../pocketcoffea:lxplus-el9-latest` (command and flavours in
[references/running.md](references/running.md)). Real runs read remote NanoAOD and need a grid proxy
(`voms-proxy-init -voms cms -rfc`), except with `ignore-grid-certificate: true` in the run options.
Prefer built-in factories (`get_nObj_min`, `get_nBtagEq`, `get_HLTsel`, `jet_hists`, `count_hist`, ...) over new
code. When you change a config, say which pipeline step each change affects.

## Gotchas

- **Skim cuts on derived collections fail.** `JetGood`, `LeptonGood`, ... do not exist at skim time. Use raw
  `Jet`/`Muon` there. Put triggers (`get_HLTsel`) in `skim`, never in `preselections`.
- **`variations["shape"]` takes calibrator names**, not sources: `jet_calibration`, `met_type1_calibration`,
  `electron_scale_and_smearing`, `muons_scale_and_resolution`, `HEM2018`, `msoftdrop_calibration`. Some docs show
  `"JESTotal"`/`"JER"` there; a wrong name fails at load time and prints the valid list. The JES/JER sources come
  from `parameters.jets_calibration.variations`; histograms get e.g. `AK4PFchs_JES_TotalUp`.
- **A weight gives Up/Down only if it is also listed in `variations["weights"]`.**
- **Data histograms get only `nominal`.** Variations are filled for MC only, and a data sample in
  `variations[...]["bysample"]` raises a `KeyError`. Data-driven weights with Up/Down (fake factors, transfer
  factors) need extra work for data templates: one data subsample per shift (`passthrough` cut) with a ratio weight
  `FF_shift/FF_nominal` in its `bysample` block, as in `tests/test_full_configs/test_custom_weights/config_weights_data_subsamples.py`.
- **Custom weights are MC-only by default** (`isMC_only = True`); set `False` to apply them to data.
- **Workers cannot import a local module** (cut, workflow or weight file): register it with
  `cloudpickle.register_pickle_by_value(module)` in the config. Build paths from `localdir`: the config is pickled
  and executed elsewhere.
- **Wrong year/xsec when two datasets share files**: custom processors must read `self.events_metadata` (or
  `self._year`, `self._sample`), not `self.events.metadata` (coffea caches metadata per file).
- **Subsample keys are `<sample>__<subsample>`** (double underscore) in `bysample` blocks.
- **Calibrator order matters**: `METCalibrator` after the jet calibrator. Pass `calibrators=` explicitly; the default
  is `[JetsCalibrator, HEM2018Calibrator, ElectronsScaleCalibrator, MuonsCalibrator, METCalibrator]`.
- **Run3: apply the jet veto map** with `get_JetVetoMap()` in `preselections` (on calibrated jets).
- **Histograms scaled twice** after merging a merged file: `postprocess` rescales again. Merge raw
  `output_job_*.coffea` once (`merge-outputs -jc <jobs_dir>` writes `output_merged.coffea`).
- **"VOMS proxy expirend or non-existing"** (sic): every run needs a proxy unless the run options set
  `ignore-grid-certificate: true` (Open Data, local files).
- **"EOS Submission is not currently supported"** from `condor@lxplus`: the jobs dir defaults to `<outputdir>/job`;
  set `jobs-dir` to an AFS path and keep `-o` on EOS. The jobs dir holds a Kerberos cache `<user>.cc`: never commit it.
- **Use the `-latest` image and the same `worker-image`.** `-stable` is older code (no `events_metadata`, old job
  layout) even with the same version number; the default `worker-image` is `-latest`.
- **`/eos/user` "Permission denied" in the container**: add `-B /run/user/$(id -u)` (Kerberos cache) to `apptainer`.
- **`--process-separately` and `--resubmit-failed` are ignored by `condor@*` executors.** Resubmit with
  `pocket-coffea check-jobs -j <jobs_dir> --recreate auto` (there is no `run --recreate-jobs`).

## Reference Files

| File                                               | Read it when                                                                                                                       |
| -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| [references/config.md](references/config.md)       | writing or changing a config: datasets, parameters, cuts, categories, weights, variations, histograms, columns, calibrators, skims |
| [references/extending.md](references/extending.md) | writing a workflow, hooks, object helpers, custom weights or calibrators; changing the framework core; tests                       |
| [references/running.md](references/running.md)     | running, executors, condor manual jobs and `check-jobs`, output format, merging, plots, datacards, debugging                       |

## Docs

- PocketCoffea documentation: <https://pocketcoffea.readthedocs.io> (configuration, concepts, recipes, running, calibrators, parameters, plots, statistical analysis)
- Source and example configs: <https://github.com/PocketCoffea/PocketCoffea> (CI mirror: <https://gitlab.cern.ch/cms-analysis/general/PocketCoffea>), `tests/test_full_configs/`
- Analysis examples: <https://github.com/PocketCoffea/AnalysisConfigs>
- coffea 0.7: <https://coffea-hep.readthedocs.io/en/v0.7.22/>
- Source of this skill: maintained in the PocketCoffea repository at
  [`.claude/skills/pocketcoffea`](https://github.com/PocketCoffea/PocketCoffea/tree/main/.claude/skills/pocketcoffea)
  (with its test prompts in `evals/`); the cms-ml marketplace copy is synced from there.
