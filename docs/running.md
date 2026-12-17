# Running the analysis
## CLI interface
Once installed in your software environemnt, either by using an apptainer image or a custom python environment,
PocketCoffea exposes different scripts and utilities with a command-line-interface (CLI)

```bash
$> pocket-coffea 

    ____             __        __  ______      ________
   / __ \____  _____/ /_____  / /_/ ____/___  / __/ __/__  ____ _
  / /_/ / __ \/ ___/ //_/ _ \/ __/ /   / __ \/ /_/ /_/ _ \/ __ `/
 / ____/ /_/ / /__/ ,< /  __/ /_/ /___/ /_/ / __/ __/  __/ /_/ /
/_/    \____/\___/_/|_|\___/\__/\____/\____/_/ /_/  \___/\__,_/


Running PocketCoffea version 0.9.11
- Documentation page:  https://pocketcoffea.readthedocs.io/
- Repository:          https://github.com/PocketCoffea/PocketCoffea

Run with --help option for the list of available commands

```

The commands and their options can be explored directly with the CLI: 
```bash
$> pocket-coffea  --help
Usage: pocket-coffea [OPTIONS] COMMAND [ARGS]...

Options:
  -v, --version BOOLEAN  Print PocketCoffea package version
  --help                 Show this message and exit.

Commands:
  build-datasets      Build dataset fileset in json format
  hadd-skimmed-files  Regroup skimmed datasets by joining different files...
  make-plots          Plot histograms produced by PocketCoffea processors
  run                 Run an analysis on NanoAOD files using PocketCoffea...
```

The `run` command is the one used to execute the analysis workflow on the datasets. This is replacing the previous
`pocket-coffea run` script, but it has the same user interface.


# Executors

The PocketCoffea analysis can be runned in different ways, locally or sending out jobs to a cluster throught the Dask
scheduling system. 

- local iterative processing
    The processor works on one chunk at a time. Useful for debugging and local testing.

- local multiprocessing
    The processor works on the chunks with multiple processes in parallel.
    Fast way to analyze small datasets locally. 

- Dask scale-up
    Scale the processor to hundreds of workers in HTCondor through the Dask scheduler.
    Automatic handling of jobs submissions and results aggregation.
  
Assuming that PocketCoffea is installed (for example inside the singularity machine), to run the analysis just use the
`pocket-coffea run` command:

```bash
$> pocket-coffea run --help

    ____             __        __  ______      ________
   / __ \____  _____/ /_____  / /_/ ____/___  / __/ __/__  ____ _
  / /_/ / __ \/ ___/ //_/ _ \/ __/ /   / __ \/ /_/ /_/ _ \/ __ `/
 / ____/ /_/ / /__/ ,< /  __/ /_/ /___/ /_/ / __/ __/  __/ /_/ /
/_/    \____/\___/_/|_|\___/\__/\____/\____/_/ /_/  \___/\__,_/


Usage: pocket-coffea run [OPTIONS]

  Run an analysis on NanoAOD files using PocketCoffea processors

Options:
  --cfg TEXT                      Config file with parameters specific to the
                                  current run  [required]
  -ro, --custom-run-options TEXT  User provided run options .yaml file
  -o, --outputdir TEXT            Output folder  [required]
  -t, --test                      Run with limit 1 interactively
  -lf, --limit-files INTEGER      Limit number of files
  -lc, --limit-chunks INTEGER     Limit number of chunks
  -e, --executor TEXT             Overwrite executor from config (to be used
                                  only with the --test options)
  -s, --scaleout INTEGER          Overwrite scaleout config
  -c, --chunksize INTEGER         Overwrite chunksize config
  -q, --queue TEXT                Overwrite queue config
  -ll, --loglevel TEXT            Console logging level
  -ps, --process-separately       Process each dataset separately
  --filter-years TEXT             Filter the data taking period of the
                                  datasets to be processed (comma separated
                                  list)
  --filter-samples TEXT           Filter the samples to be processed (comma
                                  separated list)
  --filter-datasets TEXT          Filter the datasets to be processed (comma
                                  separated list)
  --resubmit-failed               Resubmit only failed jobs from previous run
                                  (requires failed_jobs.json)
  --executor-custom-setup TEXT    Python module to be loaded as custom
                                  executor setup
  --help                          Show this message and exit.

```

To run with a predefined executor just pass the `--executor` option string when calling the the `run` command

```bash
$> pocket-coffea run --cfg analysis_config.py -o output --executor dask@lxplus
```
Have a look below for more details about the available executor setups.

### Executors availability

The `iterative` and `futures` executors are available everywhere as they run locally (single thread and multi-processing
respectively).

Add `--timeit` to an `iterative`, `futures`, or `condor@lxplus` run to print
throughput per dataset and save it next to the configuration as
`timeit/<dataset>.json`. It automatically selects enough files to approximate
the configured chunksize; local executors process one chunk and Condor creates
one job per selected dataset. It does not require `--test`, `-lf`, or `-lc`.
Re-running refreshes the datasets processed in that run and keeps other saved files.


| Site | Supported executor | Executor string|
|------|--------------------|----------------|
|lxplus| dask, condor       | dask@lxplus, condor@lxplus |
|swan| dask                 | dask@swan      |
|T3_CH_PSI| dask            | dask@T3_CH_PSI |
|DESY NAF | parsl           | parsl@DESY     |
|RWTH Aachen LX-Cluster | parsl, dask    | parsl@RWTH, dask@RWTH |
|RWTH CLAIX | parsl, dask          | parsl@CLAIX, dask@CLAIX |
|[Purdue Analysis Facility](https://analysis-facility.physics.purdue.edu)| dask | dask@purdue-af |
|[INFN Analysis Facility](https://infn-cms-analysisfacility.readthedocs.io/)| dask | dask@infn-af |
|Brown brux20 cluster | dask | dask@brux |
|Brown CCV Oscar | dask | dask@oscar |
|Maryland rubin cluster | dask, condor | dask@rubin condor@rubin |
|Fermilab LPC | dask, condor | dask@lpc, condor@lpc |

---------------------------------------

## Executors setup
The analysis processors is handled by **executors**. The setup of the executor can vary between sites. A set of
predefined executors has been prepared and configured with default options for tested analysis facilties (lxplus,
T3_CH_PSI). More sites are being included, please send us a PR when you have successfully run PocketCoffea at your
facility!

The preconfigured executors are located in the
[`pocket_coffea/executors`](https://github.com/PocketCoffea/PocketCoffea/tree/main/pocket_coffea/executors) module. 
The default options for the running options and different type of executors are stores in
[`pocket_coffea/parameters/executor_options_defaults.yaml`](https://github.com/PocketCoffea/PocketCoffea/tree/main/pocket_coffea/parameters/executor_options_defaults.yaml). 

For example:
```yaml
general:
  scaleout: 1
  chunksize: 150000
  limit-files: null
  limit-chunks: null
  retries: 20
  tree-reduction: 20
  skip-bad-files: false
  xrootd-timeout: 60
  voms-proxy: null
  ignore-grid-certificate: false
  group-samples: null

dask@lxplus:
  scaleout: 10
  cores-per-worker: 1
  mem-per-worker: "2GB"
  disk-per-worker: "2GB"
  worker-image: /cvmfs/unpacked.cern.ch/gitlab-registry.cern.ch/cms-analysis/general/pocketcoffea:lxplus-el9-stable
  death-timeout: "3600"
  queue: "microcentury"
  adaptive: false
  performance-report: true
  custom-setup-commands: null
  conda-env: false
  local-virtualenv: false

```


### Executor options
The dataset splitting (chunksize), the number of workers, memory and most other options
can be re-configured by the user via custom `my_run_options.yaml` file, that is passed to
`pocket-coffea run` command. These options are overwrite the default parameters of the
requested executor.

For example: `$> cat my_run_options.yaml`

```yaml
scaleout: 400
chunksize: 50000
queue: "espresso"
mem-per-worker: 6GB
```
then use `--custom-run-options my_run_options.yaml` to `run`:
```bash
$> pocket-coffea run  --cfg analysis_config.py -o output --executor dask@lxplus  --custom-run-options my_run_options.yaml
```

`xrootd-timeout` (seconds, default 60) is the timeout of each XRootD operation that the Coffea
`Runner` does, including the file open in the preprocessing step. Without `skip-bad-files`, one
file that does not open in this time fails the whole job. Increase it (e.g. `xrootd-timeout: 300`)
if many jobs fail with `XRootD error: [ERROR] Operation expired` when the storage is under load.

The user can also modify on the fly some run options using arguments to the `pocket-coffea
run` script. For example, limiting the number of files or number of chunks to analyse (for
testing purposes):

```bash
$> pocket-coffea run  --cfg analysis_config.py -o output --executor dask@lxplus \
              --limit-files 10  --limit-chunks 10 \
              --chunksize 150000 --queue espresso
```


### Filter datasets, samples, and years

The fileset to process can be narrowed down on the command line without editing the configuration file, using the three `--filter-*` options. Each option accepts a comma-separated list of names:

| Option | Filters on |
|--------|-----------|
| `--filter-years` | Data-taking period (e.g. `2016,2017`) |
| `--filter-samples` | Sample name as defined in the configuration (e.g. `TTToSemiLeptonic,DATA_SingleMuon`) |
| `--filter-datasets` | Individual dataset key in the fileset (e.g. `TTToSemiLeptonic_2018`) |

The filters can be combined freely:

```bash
# Run only 2018 data and MC
pocket-coffea run --cfg config.py -o output/ --filter-years 2018

# Run only two specific samples across all years
pocket-coffea run --cfg config.py -o output/ --filter-samples TTToSemiLeptonic,DATA_SingleMuon

# Run a single dataset
pocket-coffea run --cfg config.py -o output/ --filter-datasets TTToSemiLeptonic_2018
```

### Process datasets separately and group samples
By default, the `pocket-coffea run` command will run all the datasets together in one shot and a single output `output_all.coffea` is saved.
In case one wants to save intermediate outputs, it is possible to run with the `--process-separately` option, where each dataset
is processed separately and an independent output `output_{dataset}.coffea` is saved for each dataset.

In case several datasets need to be processed with the `--process-separately` option, there is the additional possibility to group datasets
belonging to the same sample, process them together and save an output `output_{group}.coffea` for each group.
To group samples during processing it is sufficient to add an extra entry to the custom `run_options.yaml` file passed to `pocket-coffea run`,
defining the dictionary `group-samples`. Each key in this dictionary corresponds to the group name, and the values of the dictionary are lists
of samples.

As an example, by adding the following snippet to the `run_options.yaml` file:

```yaml
group-samples:
  signal:
    - "ttHTobb"
    - "ttHTobb_ttToSemiLep"
  TTToSemiLeptonic:
    - "TTToSemiLeptonic"
  TTbbSemiLeptonic:
    - "TTbbSemiLeptonic"
  TTTo2L2Nu_SingleTop:
    - "TTTo2L2Nu"
    - "SingleTop"
  VJets:
    - "WJetsToLNu_HT"
    - "DYJetsToLL"
  VV_TTV:
    - "VV"
    - "TTV"
  DATA:
    - "DATA_SingleEle"
    - "DATA_SingleMuon"
```
and running the analysis with the command `pocket-coffea run --cfg config.py -ro run_options.yaml --process-separately`, will result in running
the analysis processor sequentially for 7 times, saving 7 independent outputs: `output_signal.coffea`, `output_TTToSemiLeptonic.coffea`, `output_TTbbSemiLeptonic.coffea`,
`output_TTTo2L2Nu_SingleTop.coffea`, `output_VJets.coffea`, `output_VV_TTV.coffea` and `output_DATA.coffea`.
For example, the output file `output_signal.coffea` file will contain the output obtained by processing the datasets of the samples `ttHTobb` and `ttHTobb_ttToSemiLep`,
for all the data-taking years specified in the `datasets["filter"]["year"]` dictionary in the constructor of the Configurator.

### Resubmit failed jobs

When running with `--process-separately`, any dataset or group that fails during processing is automatically tracked. After the run completes, the names of all failed datasets/groups are saved to `failed_jobs.json` inside the output directory:

```json
["dataset_A", "group_XYZ"]
```

A warning is printed at the end of the run to indicate how many jobs failed:

```
WARNING: 2 job(s) failed. Failed jobs saved to output/failed_jobs.json
```

To resubmit only the failed jobs without re-running the successful ones, use the `--resubmit-failed` flag together with `--process-separately`:

```bash
# Initial run — failed jobs are automatically saved to output/failed_jobs.json
pocket-coffea run --cfg config.py -o output/ --process-separately

# Resubmit only the failed jobs
pocket-coffea run --cfg config.py -o output/ --process-separately --resubmit-failed
# INFO: Resubmitting 2 failed jobs: ['dataset_A', 'group_XYZ']
```

The `--resubmit-failed` flag reads `failed_jobs.json` from the output directory and restricts the fileset to only the listed datasets/groups, leaving the outputs of previously successful jobs untouched.

:::{note}
`--resubmit-failed` requires `--process-separately` to be set as well.
:::

### Manual-job (HTCondor) executors

In addition to the Dask executors — which keep a Python scheduler alive on the submit
node and stream results back to it — PocketCoffea also ships **manual-job executors**
that submit one self-contained HTCondor job per chunk-group and let HTCondor do the
scheduling. Currently available:

| Executor string | Site             |
|-----------------|------------------|
| `condor@lxplus` | CERN HTCondor    |
| `condor@rubin`  | Maryland HTCondor |
| `condor@lpc`    | Fermilab LPC     |

This mode is best when:

- the run is long and you don't want to keep a Dask scheduler running for hours,
- you want each input chunk-group to live in a clearly identified, individually
  resubmittable job,
- you want to ship the analysis to a separate (singularity) container per job.

#### How it works

When `--executor condor@lxplus` (or `condor@rubin`) is used, PocketCoffea:

1. **Splits the fileset** into `N` job groups based on either `--scaleout N` (total
   number of jobs) or the run option `max-events-per-job: M` (target events per job).
   See `prepare_splitting()` in
   [`pocket_coffea/executors/executors_manual_jobs.py`](https://github.com/PocketCoffea/PocketCoffea/blob/main/pocket_coffea/executors/executors_manual_jobs.py).
2. **Pickles one `Configurator` for all jobs** to `jobs_dir/configurator_jobs.pkl`
   (unloaded, with an empty fileset) and writes each job's fileset slice to
   `jobs_dir/fileset_job_{i}.json`. The job runs
   `pocket-coffea run --cfg configurator_jobs.pkl --fileset fileset_job_{i}.json`.
   A summary `jobs_dir/jobs_config.yaml` records every job's fileset, fileset file,
   and output path.
3. **Writes a batch HTCondor submit file** (`jobs_all.sub`), a recovery template
   (`resubmit.sub`), a wrapper `job.sh`, and an empty `job_{i}.idle` flag file. The
   wrapper script copies the per-job output back to `--outputdir` once the job
   succeeds (using `xrdcp` if the output is on EOS).
4. **Submits with `condor_submit jobs_all.sub`** unless `dry-run: true` is set.

Each running job updates a flag file under `jobs_dir/`:

| Flag           | Meaning                                          |
|----------------|--------------------------------------------------|
| `job_{i}.idle`    | Waiting in the queue (also: never started)     |
| `job_{i}.running` | Picked up by HTCondor and currently executing  |
| `job_{i}.done`    | Finished successfully, output copied back      |
| `job_{i}.failed`  | Wrapper exited non-zero (e.g. xrdcp or pocket-coffea failure) |
| `job_{i}.timeout`   | Condor sent the wrapper its timeout signal                 |

lxplus logs land in `jobs_dir/logs/job_*.{out,log}`; both HTCondor streams use the single `.out` file.

#### Fermilab LPC (`condor@lpc`)

LPC differs from lxplus in two ways that the executor has to be told about, so a working
LPC run needs a couple of extra run options.

At LPC coffea is used inside an Apptainer image started by the `shell` script that
[lpcjobqueue](https://github.com/CoffeaTeam/lpcjobqueue) generates — you fetch its
`bootstrap.sh` once in your working directory and run it, which writes `shell` and
`.bashrc` alongside your code. That script bind-mounts the working directory to `/srv`,
so inside the container `os.path.abspath()` returns `/srv/...`. The schedd and the
execute nodes live outside the container and have no `/srv`, so those paths have to be
translated back before they are written into the submit files. Point
`host-path-prefix` at the real directory that is mounted on `/srv`:

```yaml
host-path-prefix: /uscms_data/d3/<user>/<workdir>
```

Leave it unset anywhere else; the translation is then a no-op.

Second, LPC execute nodes do **not** mount `/uscms_data`, and they run the bare EL9
worker node rather than your container. Two consequences:

- Set `worker-image` so `pocket-coffea` exists inside the job.
- Any file your processor opens *by path* at runtime — correction maps, scale-factor
  JSONs — has to travel with the job. List those under `extra-input-files`; HTCondor
  stages them into the job's scratch directory, which is the process working directory,
  so refer to them by **basename** in the analysis parameters.

```yaml
worker-image: /cvmfs/unpacked.cern.ch/gitlab-registry.cern.ch/cms-analysis/general/pocketcoffea:lxplus-el9-stable
extra-input-files:
  - params/my_corrections.json.gz
```

Because the worker cannot write the output directory, the coffea output is returned by
HTCondor file transfer rather than by an in-job `cp`. The same restriction means the
`job_{i}.running` / `.done` / `.failed` flag files above cannot be written from the
worker, so on LPC every job keeps the `.idle` flag it was created with, and
`check-jobs` cannot tell you the real state. Judge a job by its returned
`output_job_{i}.coffea` instead: non-empty means success, zero-length is the placeholder
left behind by a failed job.

#### Preparing jobs without submitting them

A workflow that submits the jobs itself (law, DAGMan, another batch system) can let PocketCoffea prepare
them. `prepare` writes the jobs directory described above and returns the jobs; it submits nothing and does
not copy the grid proxy:

```python
import os

from pocket_coffea.executors.executors_manual_jobs import PrepareOnlyExecutorFactory
from pocket_coffea.utils.utils import load_config

os.makedirs("output")
config = load_config("config.py", outputdir="output")    # saves configurator.pkl, which merge-outputs reads
run_options = {
    "max-events-per-job": 500_000,       # or a per-sample dict, or scaleout
    "chunksize": 100_000,                # or a per-sample dict
    "cores-per-worker": 1,
    "ignore-grid-certificate": True,     # the jobs need no grid proxy
    "jobs-dir": "jobs", "job-name": "ttbar",    # must not exist yet
}
factory = PrepareOnlyExecutorFactory(run_options, outputdir="output")
for job in factory.prepare(config, config.filesets, "output"):
    my_submit(job.script, job.arguments, job.input_files)
```

Each `PreparedJob` has its `index`, `fileset`, `chunksize`, `script`, `arguments`, `input_files` and `output_file`.
Start the script with the arguments in a directory that contains a copy of the input files. The jobs must see the
jobs directory and the output directory at the same paths. Judge a job by its `job_{i}.done` or `job_{i}.failed`
flag file, not by the exit status of the script. `check-jobs` shows the status of these jobs but does not resubmit
them, and `merge-outputs -jc` merges their outputs.

The factories of `condor@lxplus` and `condor@rubin` have the same method. There `prepare` also writes the HTCondor
submit files, like `dry-run: true`, so the jobs can be submitted later with `condor_submit jobs_all.sub` and
recovered with `check-jobs`. If the jobs use a grid proxy, one must be valid when they are prepared, and
`factory.setup()` copies it to `$HOME`, where the jobs look for it: call it before submitting them.
`condor@lpc` does not support `prepare`.

#### Submitting jobs

```bash
# Split into 50 condor jobs over the whole fileset
pocket-coffea run --cfg config.py -o output/ --executor condor@lxplus --scaleout 50

# Or target a fixed number of events per job, derived from the dataset metadata
pocket-coffea run --cfg config.py -o output/ --executor condor@lxplus \
    --custom-run-options my_run_options.yaml
```

where `my_run_options.yaml` may set:

```yaml
max-events-per-job: 2_000_000       # alternative to scaleout
job-name: "myanalysis_v3"           # subfolder under jobs-dir
jobs-dir: "/eos/user/u/user/jobs"   # default: --outputdir
queue: "workday"                    # HTCondor JobFlavour (condor@lxplus only)
accounting-group: null              # condor@lxplus: sets +AccountingGroup, e.g. "group_u_CMS.u_zh.users"
cores-per-worker: 1                 # >1 uses the futures executor inside the job
mem-per-worker: "4GB"
worker-image: "/cvmfs/unpacked.cern.ch/gitlab-registry.cern.ch/cms-analysis/general/pocketcoffea:lxplus-el9-stable"
split-by-category: false            # if true, runs split-output per job
eos-prefix: "root://eosuser.cern.ch/"
host-path-prefix: null              # condor@lpc: real host dir bind-mounted to /srv
extra-input-files: []               # condor@lpc: payload files staged next to the job
custom-setup-commands:              # extra `source ...` lines added to the job env
  - "source /cvmfs/.../setup.sh"
dry-run: false                      # true → prepare jobs_dir but skip condor_submit
```

Defaults for `condor@lxplus` and `condor@rubin` live in
[`pocket_coffea/parameters/executor_options_defaults.yaml`](https://github.com/PocketCoffea/PocketCoffea/blob/main/pocket_coffea/parameters/executor_options_defaults.yaml).
You **must** provide either `--scaleout` or `max-events-per-job` — otherwise the
splitting will produce a single job. The HTCondor `+JobFlavour` queues from shortest to
longest are `espresso`, `microcentury`, `longlunch`, `workday`, `tomorrow`, `testmatch`,
`nextweek`.

When a matching `timeit/*.json` directory exists and only `--scaleout` is given,
manual-job executors automatically give faster datasets more events per job and
slower datasets more jobs. Datasets absent from the directory use its median rate.
An explicit `max-events-per-job` always takes precedence.

##### Per-sample `max-events-per-job`

`max-events-per-job` also accepts a **dict** in the run-options YAML, mapping the
sample name (as it appears in the dataset metadata) to a per-job event budget.
This is the right setting when sample sizes are very uneven and you want short
samples in fast queues without making the long ones spawn thousands of jobs:

```yaml
max-events-per-job:
  default: 2_000_000               # fallback for samples not listed
  TTToSemiLeptonic: 500_000
  ttHTobb: 800_000
  DATA_SingleMuon: 5_000_000
```

In dict mode each dataset is split **independently**, so every condor job contains
files from exactly one sample (and one dataset). Samples that match no explicit key
fall back to `default`; if `default` is also missing the run aborts with a clear
error pointing at the offending sample. Keys that don't match any sample in the
current fileset are reported as a warning, so typos surface quickly.

##### Per-sample `chunksize`

`chunksize` (the in-job Coffea chunk size) accepts the **same dict form** as
`max-events-per-job`:

```yaml
chunksize:
  default: 150_000              # fallback for samples not listed
  TTToSemiLeptonic: 50_000      # heavier events, smaller in-job chunks
  ttHTobb: 80_000
  DATA_SingleMuon: 300_000      # cheap branches, larger chunks fine
```

Each condor job's row in `jobs_all.sub` carries **its own** chunksize value in the
`arguments` line, so the inner `pocket-coffea run --chunksize ...` call inside
the job picks up the per-sample budget. The CLI flag
`--chunksize <int>` still works as a global override; it stays an int-only
parameter (dict form is YAML-only).

A few caveats worth knowing about:

- **Pair this with the per-sample `max-events-per-job` dict.** That mode
  already isolates one sample per job, which is exactly what the chunksize
  resolver requires. If you keep uniform splitting and a job happens to
  contain files from more than one sample, the run aborts with a clear
  *"multiple samples"* error pointing at the offending job — the resolver
  refuses to silently pick one chunksize over another.
- **Batch submission is always preserved.** The per-job chunksize is fed
  into HTCondor with the inline `queue chunksize from ( ... )` form — one
  chunksize per line, embedded directly in `jobs_all.sub` — so a single
  `condor_submit jobs_all.sub` call submits everything regardless of whether
  the resolved values are uniform or vary across jobs. Every current-format
  manual directory also contains `jobs_config.yaml`, `job_state.json`, `job.sh`,
  `inner_run_options.yaml`, `jobs_all.sub`, `resubmit.sub`, `configurator_jobs.pkl`,
  and one `fileset_job_N.json` per job. The state file is
  authoritative for recovery; Rubin uses it for retries but does not support
  lxplus queue/resource escalation.
- **Unknown dict keys produce a warning** listing the samples actually
  present in the current fileset, so typos surface immediately.

This is currently implemented for the manual-job executors (`condor@lxplus`,
`condor@rubin`) only.

#### Tips

- Use `dry-run: true` to inspect the generated `jobs_dir/` tree and the submit files
  before sending them to HTCondor.
- After `condor_submit`, you can monitor the run with `condor_q` and the per-job flag
  files. To collect outputs, use `pocket-coffea merge-outputs output/output_job_*.coffea`
  (the wrapper script names outputs `output_job_{i}.coffea` per job).
- lxplus manual jobs write both HTCondor stdout and stderr to `logs/job_<cluster>.<proc>.out`;
  check-jobs and XRootD recovery inspect only these `.out` files.
- Each job is fully self-contained: it ships its pickled `Configurator`, its X509
  proxy, and the wrapper `job.sh` to the worker. The PocketCoffea code is taken from
  the container image (`worker-image`) — you don't need to ship your local checkout
  unless `local-virtualenv: true` is set.
- For resubmitting or recreating a subset of jobs (e.g. after failures), see the
  [`check-jobs`](#monitor-and-resubmit-jobs-with-check-jobs) section below.

### Forwarding Coffea-Runner options to the inner job

By default the inner `pocket-coffea run` that runs **inside each condor job**
re-derives its `run_options` from the YAML defaults only — your outer
`--custom-run-options` YAML is consumed by the submitter but is *not* shipped
to the worker. To bridge that gap, the manual-job executor writes
`jobs_dir/inner_run_options.yaml` at submit time, ships it via
`transfer_input_files`, and the wrapper passes
`--custom-run-options inner_run_options.yaml` to the inner call.

The YAML is whitelist-filtered to a small set of *Coffea-Runner-side* keys —
the ones the inner `Runner` and the inner local executor actually consume:

- `skip-bad-files`
- `tree-reduction`
- `xrootd-timeout`
- `ignore-grid-certificate` (set it to `true` for inputs that need no grid proxy, e.g. CMS Open Data on
  `eospublic`; then no proxy is required on the submitter nor inside the jobs)

Outer-only keys (`cores-per-worker`, `mem-per-worker`, `worker-image`, `queue`,
`scaleout`, `max-events-per-job`, ...) are intentionally **not** propagated:
they describe how the outer HTCondor jobs are sized and scheduled, and have no
meaning inside the worker.

The most useful CLI flag that hits this channel today is `--skip-bad-files`:

```bash
# Make every chunk-level read-error survivable, both on the submitter and inside the job
pocket-coffea run --cfg config.py -o output/ --executor condor@lxplus --skip-bad-files

# Update the inner options for a current-format jobs_dir before recreation
pocket-coffea check-jobs -j output/job --recreate auto --skip-bad-files
```

When `check-jobs --recreate --skip-bad-files` runs, only
`inner_run_options.yaml` is atomically rewritten. Current-format wrappers and
submit files already reference and transfer it.

### Monitor and (re)submit jobs with `check-jobs`

`pocket-coffea check-jobs` is the monitoring **and** (re)submission tool for the
manual-job executors. It polls a `jobs_dir/` every few seconds, prints a rich summary
of how many jobs are idle / running / done / failed (using the
`.idle / .running / .done / .failed` flag files written by the wrapper script), and can
drive resubmission of jobs in place — both reactively (babysit a run and resubmit
failures as they appear) and proactively (one-shot recreate of a chosen set of jobs).
It is the single home for manual-job resubmission; there is no `pocket-coffea run
--recreate-jobs` any more.

```bash
# Just watch the jobs (read-only)
pocket-coffea check-jobs -j /path/to/output/job

# Watch + auto-resubmit failed jobs as they appear (babysitter loop)
pocket-coffea check-jobs -j /path/to/output/job --resubmit

# One-shot: recreate specific jobs (or 'auto' = all failed/running/idle/timeout) and exit
pocket-coffea check-jobs -j /path/to/output/job --recreate 0,1,3
pocket-coffea check-jobs -j /path/to/output/job --recreate auto --use-redirector
```

If you point `-j` at the parent output directory and it contains a single subfolder
called `job`, the tool descends into it automatically.

#### Options

| Flag | Default | Purpose |
|------|---------|---------|
| `-j, --jobs-folder` | *(required)* | Folder containing the current-format job files and `job_*.{idle,running,done,failed,timeout}` markers. |
| `-d, --details` | off | Show a per-job status table in addition to the summary. |
| `-r, --resubmit` | off | Actively resubmit failed jobs with the recovery logic described below. |
| `-m, --max-resubmit` | `4` | Give up on a job after this many successful replacement submissions; the count persists across monitor restarts. |
| `-q, --queue-shift` | `1` | When HTCondor aborts a job with `SYSTEM_PERIODIC_REMOVE` (max time exceeded), bump its `+JobFlavour` by this many steps along `espresso → microcentury → longlunch → workday → tomorrow → testmatch → nextweek` before resubmitting. |
| `-n, --ncpu` | `1` | Multiply CPU and memory requests by this factor on first LXPLUS escalation. |
| `--by sample\|dataset\|none` | `sample` | Show a per-group progress table below the summary. Current-format `jobs_config.yaml` is required; pass `none` to disable. |
| `--recreate SELECTOR` | — | One-shot proactive recreate/resubmit of a chosen set of jobs, then exit (unless `--resubmit` is also given). `SELECTOR` is `auto` (all `.failed`/`.running`/`.idle`/`.timeout` jobs) or a comma list (`0,1,3` or `job_0,job_3`). Active jobs require `--remove-running`. See [One-shot / proactive recreate](#one-shot-proactive-recreate). |
| `--once` | off | Run a single monitor/resubmit iteration then exit, instead of looping until all jobs finish. |
| `--use-redirector` | off | With `--recreate`, rewrite every file through the global xrootd redirector (`root://xrootd-cms.infn.it//`) without Rucio lookups. Takes precedence over `--blocklist-sites`. |
| `--blocklist-sites` | — | With `--recreate`, comma-separated CMS/Rucio site names (for example `T2_CH_CERN`) to avoid. XRootD prefixes are resolved from the site map and are not accepted here. Files at a blocklisted site are rewritten to an alternative replica via Rucio. |
| `--recreate-queue` | — | With `--recreate`, force an lxplus job to this HTCondor queue. It is rejected for Rubin, which does not support queue/resource escalation. |
| `--skip-bad-files` | off | With `--recreate`, enable Coffea skip-bad-files in the shared `inner_run_options.yaml` for this jobs directory. |
| `--remove-running` | off | With `--recreate`, `condor_rm` each recreated job's still-queued (running/idle) HTCondor instance before resubmitting, so a stuck job can't keep running and double-write its output. The instance is matched by the unique `fileset_job_<n>.json` in its lxplus `Args` ClassAd. |
| `--split-jobs SELECTOR` | — | One-shot: split `.failed`/`.timeout` jobs in smaller jobs at file level and submit them, then exit (unless `--resubmit` is also given). `SELECTOR` is `all` or a comma list. See [Split failing jobs](#split-failing-jobs). Not combinable with `--recreate`. |
| `--split-factor N` | `2` | With `--split-jobs`, number of new jobs for each split job (at most its number of files). |

#### One-shot / proactive recreate

`--recreate` runs a single pass over a chosen set of jobs and then exits (or, with
`--resubmit`, continues into the babysitter loop afterwards). Unlike `--resubmit` — which
only reacts to jobs that have *already* failed — `--recreate` can act on `.running` and
`.idle` jobs too, which is what you want when you decide mid-run to move everything off a
flaky site or straight onto the global xrootd redirector.

```bash
# Recreate specific jobs, forcing them onto a longer HTCondor queue
pocket-coffea check-jobs -j output/job --recreate 0,1,3 --recreate-queue longlunch

# Recreate every non-done job, routing all files through the global redirector,
# killing the old still-running condor instances first so they don't double-run
pocket-coffea check-jobs -j output/job --recreate auto --use-redirector --remove-running

# Recreate + then babysit the resubmitted jobs
pocket-coffea check-jobs -j output/job --recreate auto --blocklist-sites T1_DE_KIT --resubmit
```

For each job the **original** fileset is taken from `jobs_config.yaml` (so repeated
recreates don't compound), then rewritten: with `--use-redirector` every file is pointed
at `root://xrootd-cms.infn.it//` (no Rucio); otherwise jobs whose latest `.out` contains an
XRootD failure get a per-file alternate-site lookup, and any `--blocklist-sites` files are
migrated to a non-blocklisted replica (falling back to the redirector if none is found).
The rewritten fileset is written back into `fileset_job_{i}.json`; the original
`jobs_config.yaml` is untouched. `--recreate-queue` overrides the queue stored in
the candidate recovery state, which is rendered through `resubmit.sub` for the
replacement submission (overriding the implicit one-step bump applied to
`.timeout` jobs).

Recreating a job that is still `.running`/`.idle` requires `--remove-running`. check-jobs
uses the lxplus ClassAd constraint matching the unique `fileset_job_<n>.json` in its
`Args` ClassAd, verifies `condor_rm` succeeds, and only then submits the replacement.
`job_1` is never confused with `job_10`.

Without `--resubmit` or `--recreate`, `check-jobs` is read-only: it may infer a
Condor-log failure for display, but it does not create/remove markers, rewrite
submit files or pickles, update `job_state.json`, scale resources, or submit/remove
Condor jobs. Recovery markers and queue/resource changes are materialised only by
the active recovery modes.

:::{note}
`--recreate` is locked to the fileset that was pickled in `jobs_config.yaml` at submission
time; it does not re-read the dataset JSON. To incorporate new files or new sites, rebuild
the dataset with `build-datasets` and resubmit from scratch. The queue rewrite only applies
to pools that schedule by `+JobFlavour` (lxplus); the rubin/UMD pool uses `+MaxRuntime`, so
queue bumping is a no-op there.
:::

#### Split failing jobs

A job with many input files can fail again and again: each worker-side XRootD retry
reprocesses the whole job, and a longer queue does not make the job smaller.
`--split-jobs` replaces such a job with smaller jobs, at file level (a single file is never
split):

```bash
# Split every .failed/.timeout job in up to 4 jobs and submit them
pocket-coffea check-jobs -j output/job --split-jobs all --split-factor 4

# Split two jobs, then babysit everything
pocket-coffea check-jobs -j output/job --split-jobs 639,562 --resubmit
```

- The new jobs get integer ids after the highest id ever used in this jobs directory
  (ids are never reused). They take the files from the old job's pickle, and the queue,
  chunksize and CPU/memory requests from its `job_state.json` entry, with
  `resubmissions` reset to 0. All new jobs go in one `condor_submit`; if it fails,
  nothing is changed.
- The new jobs replace the old one in `job_state.json` and in
  `jobs_config.yaml["jobs_list"]`, so `merge-outputs -jc` merges their outputs and ignores
  the old job. The split is recorded under `jobs_config.yaml["split_jobs"]`
  (`{old_job: [new jobs]}`).
- The pickle and marker of the old job move to `split/`; its logs stay in `logs/`.
- Only `.failed` and `.timeout` jobs are split: an active job could still finish and write
  its output. Jobs with one file are reported and stay `.failed`.

#### What `--resubmit` actually does

For every job whose flag file is `.failed`, `check-jobs` inspects its latest `.out` log.
The wrapper already retries XRootD failures against alternate sites before exposing a
failure. An XRootD failure is an XRootD error (for example a timeout), a file that is not
found, or a replica with wrong content: a decompression error (`Corrupt input data`) or an
uproot `DeserializationError` (a file with the correct size but, for example, regions of zeros).
A timeout creates a `.timeout` marker; the monitor converts it to `.failed`,
bumps the job's `+JobFlavour`, and scales its CPU/memory request once. For ordinary
non-XRootD failures, the first resubmission keeps the current queue and
resources; a later failure after a successful resubmission advances the queue and
applies the one-time CPU/memory scaling. XRootD recovery exhaustion remains an
unchanged-config retry and does not trigger that escalation. Timeouts follow their
separate queue/resource escalation path.

For newly created lxplus directories, the monitor writes one `resubmit_now.sub` from
`resubmit.sub` and `job_state.json`, containing every failed job in that polling pass,
then submits that single batch. The marker files are changed to `.idle` only after the
batch submission succeeds, and successful replacement counts persist in `job_state.json`.
Recovery is supported only for manual-job directories produced by the same
consolidated format. Older or incomplete directories fail immediately and must
be resubmitted with the current PocketCoffea version.

The tool exits automatically when `done + definitively failed == total`, and prints the suggested
next command:

```
All jobs are completed
Now merge outputs with merge-outputs -jc <jobs-folder>
```

Use `Ctrl-C` to detach at any time — the script does not own the jobs, so leaving it
just stops monitoring.

:::{note}
The one-shot `--recreate` pass re-derives each fileset from
`jobs_config.yaml`, renders a candidate submit file from `resubmit.sub`,
and commits the replacement only after scheduler acceptance. Avoid running two
`check-jobs --resubmit` or `--recreate` processes against the same directory.

For new LXPLUS manual-job directories, `job_state.json` is authoritative for each job's
queue, chunksize, CPU count, and memory. Proactive and reactive recovery render
temporary submit text from that state and `resubmit.sub`. The submission metadata in
`jobs_config.yaml` records whether a grid
certificate was required and which proxy transfer path was used. The sole retry
counter is `job_state.json`'s `resubmissions` field: successful reactive or
proactive replacements increment it, while failed scheduler submissions do not.

The timeit rate is measured per worker. LXPLUS runtime forecasts divide the estimated
event time by the requested worker count when the wrapper selects Futures (`>1` CPU);
iterative jobs remain single-worker estimates.
:::

### Merging skim outputs with a skipped input file

When you merge the per-job outputs of a **skimming** workflow with
`merge-outputs`, PocketCoffea writes a new `skimmed_dataset_definition.json` and
checks, for every dataset, that the number of initial events in the dataset
metadata matches the `cutflow["initial"]` count. A mismatch normally aborts the
merge:

```
ERROR: The number of initial events in the metadata is different from the number of initial events in the cutflow for dataset TTW_2022_postEE
Exception: Inconsistent number of initial events in the output of the skimming processing
```

This is the expected behaviour: it catches input chunks that were silently lost.
But if you **intentionally** skipped a corrupted input file during processing,
the mismatch is legitimate for that one dataset. Use
`--skip-initial-events-check <dataset>` to downgrade the error to a warning for
the named dataset(s) only — every other dataset still aborts on a mismatch:

```bash
# Tolerate the mismatch for one dataset (repeat the flag for more)
merge-outputs -jc /path/to/output/job \
    --skip-initial-events-check TTW_2022_postEE
```

The flag is repeatable (`--skip-initial-events-check A --skip-initial-events-check B`).

:::{note}
The skimmed dataset's `nevents` and `skim_efficiency` for the affected sample
will be computed from the events that were actually processed, so its
cross-section normalisation will be slightly off by the contribution of the
dropped file. Only use this when that residual mismatch is acceptable.
:::

### Customize the executor software environment
The software environment where the executor runs the analysis is defined by the python environment where the analysis is
launched but also by the executor options. 

In particular if the user is using a `virtual environment` or `conda` to develop the core PocketCoffea code inside a singularity
image, there is an option to make the remote executors pickup the correct python env.

Just specify  `local-virtualenv: true` in the custom run options for virtualenv inside the singularity or `conda-env:
true` for using the conda (or mamba/micromamba) env activated where the `pocket-coffea run` script is run.

:::{admonition} Local environment support
:class: warning
The local environment propagation to the remote executors has been implemented at the moment for lxplus and some other
sites.  It is dependent of the presence of a shared filesystem to propagate the environment to the workers and activate
it before executing the dask worker jobs. 
:::

Moreover the user can add a list of completely custom setup commands that are run inside a worker job before executing
the analysis processor. Just specify them in the run options user file `my_run_options.yaml`:

```yaml
custom-setup-commands:
  - echo $HOME
  - source /etc/profile.d/conda.sh
  - export CUSTOM_VARIABLE=1
```

## Dask scheduler on lxplus
The dask scheduler started by the `pocket-coffea run` script needs to stay alive in the user interactive session. 
This means that if you start a runner process directly in the lxplus machine (in a singularity session) you cannot
logout from the session. 

The solution is using the `tmux` program to keep your analysis session in the background. `tmux` allows you to create a
session, detach from it, exit lxplus, and at the next login reattch to the running session. 

This service needs to be activate, only once, for your user with `systemctl --user enable --now tmux.service`. The full
documentation about this (new) feature is available on the [Service
Portal](https://cern.service-now.com/service-portal?id=kb_article\&n=KB0008111).

Once setup you can start a tmux session as:
```bash
tmux new -s your-session-name
# start an apptainer image and launch your analysis

# press `Ctrl+b d` to detach from the session
```
your running session are visible with `tmux ls`. To reconnect do `tmux a -t your-session-name`. Look
[here](https://tmuxcheatsheet.com/) for more info about tmux. 


## Easy debugging

The easiest way to debug a new processor is to run locally on a single process. The `run` command has
the `--test` options which enables the `iterative` processor independently from the running configuration specified in
the configuration file. The processor is run on a file of each input dataset. If you set the `--process-separately` flag, the datasets are processed separately. Otherwise all datasets are processed at once.

```bash
$ pocket-coffea run --cfg config.py --test
```

If you want to run locally with multiple processes for a fixed number of chunks just use the options:

```bash
$ pocket-coffea run --cfg config.py --test -e futures -s 4 --limit-files 10 --limit-chunks 10 
```


## Adding support for a new executor/site

If you want to run PocketCoffea in a analysis environment that is still not centrally implemented you can implement a
custom `ExecutorFactory` and pass it to the `pocket-coffea run` script on the fly. In practice, this means that the user is free
to define from scratch the configuration of its cluster for running with Dask for example. 

Have a look at
[`pocket_coffea/executors/executors_lxplus.py`](https://github.com/PocketCoffea/PocketCoffea/tree/main/pocket_coffea/executors/executors_lxplus.py)
for a full-fledged example. 

The user factory must implement a class deriving from
[ExecutorFactoryABC](https://github.com/PocketCoffea/PocketCoffea/tree/main/pocket_coffea/executors/executors_base.py). 
The factory returns an instance of a Executor that is passed to the coffea Runner. 

```python
# custom executor defined in my_custom_executor.py by the user

from pocket_coffea.executors.executors_base import ExecutorFactoryABC
from .executors_base import IterativeExecutorFactory, FuturesExecutorFactory

from coffea import processor as coffea_processor


class ExecutorFactoryCustom(ExecutorFactoryABC):
    def get(self):
        return coffea_processor.dask_executor(**self.customized_args())

    def setup(self):
        """This function is called by the base class constructor"""
        # do all the needed setup
        self.start_custom_dask_cluster()

    def start_custom_dask_cluster(self):
        self.dask_cluster = None  # custom configuration

    def customized_args(self):
        """This function customized the args that coffea uses to instantiate
        the executor class passed by the get() method"""
        args = super().customized_args()
        args["custom-arg"] = "..."
        return args

    def close(self):
        # cleanup
        self.dask_cluster.close()


def get_executor_factory(executor_name, **kwargs):
    if executor_name == "iterative":
        return IterativeExecutorFactory(**kwargs)
    elif executor_name == "futures":
        return FuturesExecutorFactory(**kwargs)
    elif executor_name == "dask":
        return ExecutorFactoryCustom(**kwargs)
```

The user's module must implement a `get_executor_factory(string, run_options)` method which returns the instantiated Executor. 

The module is then used like this:

```bash
$> pocket-coffea run --cfg analysis_config.py -o output --executor dask  --executor-custom-setup my_custom_executor.py
--run-options my_run_options.yaml
```


:::{tip}
When the setup is working fine we would highly appreciate a PR to add the executor to the list of centrally supported
sites with default options!
:::
