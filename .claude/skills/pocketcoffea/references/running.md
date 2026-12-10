# Running and post-processing PocketCoffea

Read this reference when you run a PocketCoffea analysis, submit and resubmit HTCondor or dask jobs, read or merge
`.coffea` outputs, make plots or Combine datacards, or debug a failed run.

Doc pages are in `docs/` of a PocketCoffea clone and at <https://pocketcoffea.readthedocs.io>; source paths are
relative to the PocketCoffea repository root.

Full docs: `docs/running.md` (CLI, executors, condor manual jobs, check-jobs), `docs/plots.md`,
`docs/cutflow_plots.md`, `docs/statistical_analysis.md`, `docs/concepts.md` "Output format".
Every command has `--help`; trust `--help` over memory when flags differ.

## Contents

1. Software environment
2. Running
3. Executors and run options
4. Condor manual jobs (condor@lxplus)
5. Output format and reading it
6. Merging and splitting
7. Plots
8. Datacards (Combine)
9. Debugging failures

## 1. Software environment

- Use the PocketCoffea apptainer image on CVMFS. Recommended: **`-latest`** (built from `main`):

  ```bash
  apptainer shell -B /afs -B /cvmfs -B /eos -B /tmp -B /run/user/$(id -u) \
      /cvmfs/unpacked.cern.ch/gitlab-registry.cern.ch/cms-analysis/general/pocketcoffea:lxplus-el9-latest
  ```

  `-B /run/user/$(id -u)` makes the Kerberos cache visible: without it `/eos/user` gives "Permission denied" inside
  the container. `condor_submit`/`condor_q` work inside the `lxplus-el9` images (tested on lxplus, Dec 2026).

- Image flavours: `-latest` = `main` branch; `-stable` = an older release, which can lack features described here
  (e.g. `events_metadata`, the shared `configurator_jobs.pkl` job layout) even when it prints the same version
  number; one image per tagged version. Check with `pocket-coffea --version true` (the flag needs a value).
- The condor/dask executors start their workers in the run option `worker-image` (default `...:lxplus-el9-latest`).
  Set it to the image you submit from, so the workers run the same code.
- Test local changes to the framework without a venv: inside the image, point `PYTHONPATH` to your PocketCoffea
  clone, so Python imports the clone instead of the installed package:

  ```bash
  export PYTHONPATH=/afs/cern.ch/work/<u>/<user>/PocketCoffea      # the clone root, on AFS for condor jobs
  python -c 'import pocket_coffea; print(pocket_coffea.__file__)' # must print the clone path
  ```

  For `condor@lxplus` jobs, add the same export to the run options, so each job imports the clone too:

  ```yaml
  custom-setup-commands:
    - export PYTHONPATH=/afs/cern.ch/work/<u>/<user>/PocketCoffea:$PYTHONPATH
  ```

  Keep the submit-side `PYTHONPATH` to the clone path only: the executor builds the job's runner path as
  `$PYTHONPATH/pocket_coffea/scripts/runner.py`. The CLI entry points (`pocket-coffea`, `runner`) still come from
  the image, but they import `pocket_coffea` from `PYTHONPATH`, so a new CLI option in the clone works; a new
  console script in `pyproject.toml` needs `python -m pocket_coffea.scripts.<module>` instead.

- Grid proxy: by default every `pocket-coffea run` asks for a valid VOMS proxy and stops with
  "VOMS proxy expirend or non-existing" (sic) without one: `voms-proxy-init -voms cms -rfc --valid 168:0`.
  Inputs that need no grid authentication (CMS Open Data on `eospublic`, local files): put
  `ignore-grid-certificate: true` in the run options (`-ro`); the manual condor executors also pass it to the jobs
  (`jobs_dir/inner_run_options.yaml`). `voms-proxy: <path>` uses a proxy at another path.

## 2. Running

```bash
pocket-coffea run --cfg config.py -o output_dir --test            # iterative, 2 files per dataset: always first
pocket-coffea run --cfg config.py -o output_dir --test -lc 2       # limit chunks
pocket-coffea run --cfg config.py -o output_dir --test -e futures -s 4 -lf 10 -lc 10
pocket-coffea run --cfg config.py -o output_dir -e dask@lxplus -ro my_run_options.yaml
pocket-coffea run --cfg config.py -o output_dir -e condor@lxplus -s 200
pocket-coffea run --cfg output_dir/configurator.pkl -o new_dir      # rerun a saved config
```

- `runner` is the same command as `pocket-coffea run`.
- Filters without editing the config: `--filter-years 2018`, `--filter-samples A,B`, `--filter-datasets X_2018`.
- `--timeit` measures throughput per dataset (used by condor splitting later).
- `-ps/--process-separately`, `--resubmit-failed`, `--group-samples` work only with dask/futures executors, not with
  `condor@*` (silently ignored there).

## 3. Executors and run options

Local: `iterative`, `futures`. Sites: `dask@lxplus`, `condor@lxplus`, `dask@swan`, `dask@T3_CH_PSI`, `parsl@DESY`,
`dask@RWTH`, `dask@purdue-af`, `dask@infn-af`, `dask@lpc`, `condor@lpc`, `dask@rubin`, `condor@rubin`, ...
Run options YAML (`-ro`) overrides defaults from `pocket_coffea/parameters/executor_options_defaults.yaml`:

```yaml
scaleout: 200
chunksize: 100000
queue: "microcentury"
mem-per-worker: 4GB
xrootd-timeout: 300 # raise if many "Operation expired" errors
skip-bad-files: false
```

## 4. Condor manual jobs (`condor@lxplus`)

One self-contained HTCondor job per slice of the fileset; no scheduler stays alive. Best for long runs and skims.

- Splitting: `--scaleout N` (N jobs) or `max-events-per-job: M` in run options (scalar, or dict per sample with a
  `default`). Files are atomic: one big file is one job. Without either, you get one job.
- Other options: `job-name`, `jobs-dir`, `queue` (`espresso`, `microcentury`, `longlunch`, `workday`, `tomorrow`,
  `testmatch`, `nextweek`), `mem-per-worker`, `cores-per-worker`, `worker-image`, `split-by-category`,
  `custom-setup-commands`, `dry-run: true` (prepare without submit).
- Jobs dir has `configurator_jobs.pkl`, `fileset_job_<i>.json`, `jobs_config.yaml`, `job.sh`, `jobs_all.sub`,
  `logs/`, and status flags `job_<i>.{idle,running,done,failed,timeout}`.
- **Keep the jobs dir on AFS, not on EOS.** By default it is `<outputdir>/job`; with `-o /eos/...` the condor
  Log/Output/Error files are on EOS and lxplus HTCondor refuses the submission ("EOS Submission is not currently
  supported"). Set `jobs-dir: <AFS path>` in the run options and keep `-o` on EOS for the `.coffea` outputs.
- **The jobs dir holds a Kerberos credential cache** (`<user>.cc`) for condor. Never commit or share the jobs dir;
  delete the file when the jobs are done.
- Monitor and resubmit with `check-jobs`:

```bash
pocket-coffea check-jobs -j output_dir/job                 # watch
pocket-coffea check-jobs -j output_dir/job -d              # per-job table
pocket-coffea check-jobs -j output_dir/job --resubmit      # babysit, resubmit failures (queue escalation)
pocket-coffea check-jobs -j output_dir/job --recreate auto --use-redirector       # one-shot, redirect files
pocket-coffea check-jobs -j output_dir/job --recreate 3,7 --blocklist-sites T2_XX_YYY
pocket-coffea check-jobs -j output_dir/job --split-jobs all --split-factor 4       # split failing jobs
pocket-coffea inspect-job output_dir/job/job_3 -f -m       # what files/metadata a job has
```

Resubmission rewrites `fileset_job_<i>.json` in place; it never re-reads the dataset JSON. Use
`--remove-running` when recreating jobs that may still run, to avoid double outputs.

- Merge at the end: `pocket-coffea merge-outputs -jc output_dir/job` (writes `output_dir/output_merged.coffea` by
  default; `-o` sets another name).

## 5. Output format

File names: a local/dask run writes `output_all.coffea` (or `output_<group>.coffea` with `--process-separately`);
manual condor jobs write `output_job_<i>.coffea`, and `merge-outputs -jc` writes `output_merged.coffea`.
The file (load with `coffea.util.load`) is a dict:

- `variables[hist_name][sample][dataset]` -> `hist.Hist` with axes `cat`, `variation`, then the configured axes.
  Data histograms have **no `variation` axis** (index them with `{"cat": ...}` only).
- `columns[sample][dataset][category][column]` -> `column_accumulator` (`.value` is a NumPy array).
- `cutflow`: `cutflow["initial"|"skim"][dataset]` = event count, `cutflow["presel"][dataset][variation]`,
  `cutflow[category][dataset][sample][variation]` for categories. `sumw[category][dataset][sample]`, `sumw2`, `sum_genweights`, `datasets_metadata["by_datataking_period"][year][sample]`, `processing_metadata`.
- MC histograms are already normalized (`genWeight * lumi * XS / sum_genweights`), with the luminosity of the
  full year from the parameters, not of the processed data files.
- `sum_genweights` is float32: compare two runs (e.g. local vs condor) with a relative tolerance (~1e-6).
- The output dir also holds `configurator.pkl`, `parameters_dump.yaml`, `config.json`.

```python
from coffea.util import load
out = load("output_dir/output_all.coffea")
h = out["variables"]["nJetGood"]["TTToSemiLeptonic"]["TTToSemiLeptonic_2018"]
h[{"cat": "2b", "variation": "nominal"}].values()
```

## 6. Merging and splitting

- `merge-outputs output_dir/output_*.coffea -o output_all.coffea` or `merge-outputs -jc <jobs_dir> -o ...`
  (`-jc` takes the jobs directory, although `--help` says "Job configuration file").
  Options: `-es` exclude samples, `-var` keep only some histograms, `-m` max memory, `--replace` to patch a base file.
  **Merge raw job outputs in one call**; merging merged files rescales the histograms twice.
- `split-output` splits a big output by category; `merge-columns` merges column outputs.
- Skims: `hadd-skimmed-files -fl output_all.coffea -o <outdir> -e 400000 -s 6 [--dry]` writes hadd jobs
  (`-fs` filters samples); `--check` with the same arguments validates the finished hadd and writes `hadd_failed.*`
  for resubmission.

## 7. Plots

```bash
make-plots -inp output_dir -o output_dir/plots -j 8            # reads output_merged.coffea + parameters_dump.yaml
make-plots -inp output_dir -i output_dir/output_all.coffea     # local run: give the file explicitly
make-plots -i out.coffea --cfg parameters_dump.yaml -o plots   # explicit files
make-plots -inp output_dir -oc 2b -oh 'JetGood_pt.*' --log-y   # filter categories / histograms (regex)
make-plots -inp output_dir -op my_plotting_style.yaml          # override labels, colors, sample grouping, blinding
make-plots -inp output_dir --compare                           # shape comparison instead of data/MC
plot-cutflow ...                                               # see docs/cutflow_plots.md
```

Options use dashes (`--only-cat`, `--only-hist`, `--no-syst`); `docs/plots.md` still shows older underscore names.
The text next to the CMS logo comes from `plotting_style.cms_label` in the `-op` YAML (e.g. `"Private work"`;
for CMS Open Data use "CMS Open Data" or "Private work", never "Preliminary").
Check `make-plots --help`. Plot style keys
(`labels_mc`, `colors_mc`, `samples_groups`, `exclude_samples`, `rescale_samples`, `blind_hists`, ...) are in
`pocket_coffea/parameters/plotting_style.yaml` and `docs/plots.md`.

## 8. Datacards (Combine)

`pocket_coffea.utils.stat`: `MCProcess`, `DataProcess`, `MCProcesses`, `DataProcesses`, `SystematicUncertainty`
(`lnN` or `shape`), `Systematics`, `Datacard`; `combine_datacards` in `pocket_coffea.utils.stat.combine`.
One `Datacard` per category, built from `out["variables"][var]`, `out["datasets_metadata"]`, `out["cutflow"]`;
`datacard.dump(directory, card_name, shapes_name)`. Processes are split per year (`{process}_{year}`); data is one
`data_obs`. Artificial variations / rescaling: `utils/stat/shape_manipulation.py`. Read
`docs/statistical_analysis.md` and, in a PocketCoffea clone, its `CLAUDE.md` (rateParam shape-only option) before using them.

## 9. Debugging failures

- Exceptions in `--test` mode point to your workflow or cut code; rerun with `-ll DEBUG`.
- `KeyError` on a collection in a cut or histogram: the collection is not created in the workflow, or the cut is in
  `skim` but uses a corrected collection.
- `variation ... not available` at load time: the weight/calibrator name is wrong; the error prints the valid list.
- Workers cannot import your module: add `cloudpickle.register_pickle_by_value(module)` in the config.
- XRootD `Operation expired` / file open errors: raise `xrootd-timeout`, use `--recreate ... --use-redirector` or
  `--blocklist-sites`, or `skip-bad-files` (with care: cutflow and sumw lose those events).
- Wrong year/xsec when datasets share files: custom code reads `self.events.metadata`; use `self.events_metadata`.
- Condor job logs: `jobs_dir/logs/job_<i>.out`; held jobs: `condor_q -hold`.
