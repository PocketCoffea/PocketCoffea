import os
import socket
import subprocess
from coffea import processor as coffea_processor
from .executors_base import ExecutorFactoryABC
from .executors_manual_jobs import (
    ExecutorFactoryManualABC,
    build_job_script,  # noqa: F401 (kept importable from here)
    get_worker_env,
)
from .executors_base import IterativeExecutorFactory, FuturesExecutorFactory
from pocket_coffea.utils.network import check_port
from pocket_coffea.parameters.dask_env import setup_dask
from pocket_coffea.utils.configurator import Configurator
import json
from statistics import median
import click
from rich.console import Console
from rich.table import Table
from pocket_coffea.utils.benchmarking import load_sample_throughputs
from pocket_coffea.utils.htcondor_queue import (
    QUEUE_SECONDS,
    queue_for_runtime,
)

CONDOR_GRACEFUL_SHUTDOWN_SECONDS = 5 * 60


def build_condor_shutdown_policy():
    """Return the submit attributes used for the five-minute timeout warning."""
    return {
        "periodic_remove": (
            "(JobStatus == 2) && (JobCurrentStartDate =!= UNDEFINED) && "
            f"((time() - JobCurrentStartDate) > "
            f"(MaxRuntime - {CONDOR_GRACEFUL_SHUTDOWN_SECONDS}))"
        ),
        "want_graceful_removal": True,
        "job_max_vacate_time": CONDOR_GRACEFUL_SHUTDOWN_SECONDS,
        "kill_sig": 15,
    }


def build_condor_job_state(per_job_chunksize, per_job_queue, cpus, memory):
    if isinstance(per_job_queue, str):
        per_job_queue = [per_job_queue] * len(per_job_chunksize)
    if len(per_job_queue) != len(per_job_chunksize):
        raise ValueError("per_job_chunksize and per_job_queue must have the same length")
    return {
        str(i): {
            "queue": queue,
            "chunksize": chunksize,
            "request_cpus": cpus,
            "request_memory": memory,
            "resources_scaled": False,
            "resubmissions": 0,
        }
        for i, (chunksize, queue) in enumerate(zip(per_job_chunksize, per_job_queue))
    }


class DaskExecutorFactory(ExecutorFactoryABC):

    def __init__(self, run_options, outputdir, **kwargs):
        self.outputdir = outputdir
        super().__init__(run_options, **kwargs)
        
    def setup(self):
        ''' Start the DASK cluster here'''
        self.setup_proxyfile()
        # Setup dask general options from parameters/dask_env.py
        import dask.config
        from distributed import Client
        setup_dask(dask.config)

        # Spin up a HTCondor cluster for dask using dask_lxplus
        from dask_lxplus import CernCluster
        if "lxplus" not in socket.gethostname():
                raise Exception("Trying to run with dask/lxplus not at CERN! Please try different runner options")

        n_port = self.run_options.get("dask-scheduler-port", 8786)
        while not check_port(n_port):
            print(f">> Port {n_port} is already occupied, trying port {n_port + 1}...")
            n_port += 1
        print(">> Creating dask-lxplus cluster transmitting on port:", n_port)
        # Creating a CERN Cluster, special configuration for dask-on-lxplus
        log_folder = "condor_log"
        self.dask_cluster = CernCluster(
                cores=self.run_options['cores-per-worker'],
                memory=self.run_options['mem-per-worker'],
                disk=self.run_options['disk-per-worker'],
                image_type="singularity",
                worker_image=self.run_options["worker-image"],
                death_timeout=self.run_options["death-timeout"],
                scheduler_options={"port": n_port, "host": socket.gethostname()},
                log_directory = f"{self.outputdir}/{log_folder}",
                # shared_temp_directory="/tmp"
                job_extra={
                    "log": f"{self.outputdir}/{log_folder}/dask_job_output.log",
                    "output": f"{self.outputdir}/{log_folder}/dask_job_output.out",
                    "error": f"{self.outputdir}/{log_folder}/dask_job_output.err",
                    "should_transfer_files": "Yes", #
                    "when_to_transfer_output": "ON_EXIT",
                    "+JobFlavour": f'"{self.run_options["queue"]}"'
                },
                env_extra=get_worker_env(self.run_options,self.x509_path,"dask"),
            )

        #Cluster adaptive number of jobs only if requested
        print(">> Sending out jobs")
        self.dask_cluster.adapt(minimum=1 if self.run_options["adaptive"]
                                else self.run_options['scaleout'],
                      maximum=self.run_options['scaleout'])
        
        self.dask_client = Client(self.dask_cluster)
        print(">> Waiting for the first job to start...")
        self.dask_client.wait_for_workers(1)
        print(">> You can connect to the Dask viewer at http://localhost:8787")

        # if self.run_options["performance-report"]:
        #     self.performance_report_path = os.path.join(self.outputdir, f"{log_folder}/dask-report.html")
        #     print(f"Saving performance report to {self.performance_report_path}")
        #     self.performance_report(filename=performance_report_path):

        
    def get(self):
        return coffea_processor.dask_executor(**self.customized_args())

    def customized_args(self):
        args = super().customized_args()
        # in the futures executor Nworkers == N scaleout
        args["client"] = self.dask_client
        args["treereduction"] = self.run_options["tree-reduction"]
        args["retries"] = self.run_options["retries"]
        return args

    def close(self):
        self.dask_client.close()
        self.dask_cluster.close()

#--------------------------------------------------------------------
# Manual jobs executor

class ExecutorFactoryCondorCERN(ExecutorFactoryManualABC):
    def get(self):
        pass

    def prepare_splitting(self, filesets):
        timeit_path = self.run_options.get("_timeit-dir")
        throughputs = load_sample_throughputs(timeit_path) if timeit_path else {}
        queue = self.run_options["queue"]
        threshold = self._queue_threshold()
        if queue == "auto" and not throughputs:
            raise click.ClickException(
                "--queue auto requires at least one valid timeit/*.json throughput file"
            )

        jobs = super().prepare_splitting(filesets)
        if queue == "auto":
            fallback = median(throughputs.values())
            rates = {dataset: throughputs.get(dataset, fallback) for dataset in filesets}
            job_seconds = self._job_runtime_seconds(filesets, jobs, rates)
            self._per_job_queue = [
                queue_for_runtime(seconds, threshold) for seconds in job_seconds
            ]
        else:
            rates = throughputs
            job_seconds = None
            self._per_job_queue = [queue] * len(jobs)
        if throughputs:
            self._print_runtime_forecast(
                filesets, jobs, throughputs, self._per_job_queue,
                rates, job_seconds, queue == "auto",
            )
        return jobs

    def _queue_threshold(self):
        try:
            threshold = float(self.run_options.get("queue_time_threshold_percent", 80))
        except (TypeError, ValueError):
            raise click.ClickException("queue_time_threshold_percent must be a number")
        if not 0 < threshold < 100:
            raise click.ClickException("queue_time_threshold_percent must be between 0 and 100")
        return threshold

    def _job_runtime_seconds(self, filesets, jobs, rates):
        workers = max(1, int(self.run_options["cores-per-worker"]))
        job_seconds = []
        for job in jobs:
            seconds = 0.0
            for dataset, split in job.items():
                nfiles = len(filesets[dataset]["files"])
                if nfiles == 0:
                    raise click.ClickException(f"Cannot estimate runtime for empty dataset {dataset!r}")
                average_events = int(filesets[dataset]["metadata"]["nevents"]) / nfiles
                seconds += len(split["files"]) * average_events / (rates[dataset] * workers)
            job_seconds.append(seconds)
        return job_seconds

    def _print_runtime_forecast(
        self, filesets, jobs, throughputs, per_job_queue,
        rates, job_seconds, auto,
    ):
        queue = self.run_options["queue"]
        threshold = self._queue_threshold()
        if not auto and queue not in QUEUE_SECONDS:
            raise click.ClickException(
                f"Cannot estimate queue usage for unknown LXPLUS queue {queue!r}"
            )

        rows = []
        whole_job_seconds = job_seconds if auto else [
            None if any(dataset not in rates for dataset in job)
            else self._job_runtime_seconds(filesets, [job], rates)[0]
            for job in jobs
        ]
        for dataset, fileset in filesets.items():
            rate = rates.get(dataset)
            if rate is None and not auto:
                rows.append((1, 0, dataset, None, None))
                continue
            nfiles = len(fileset["files"])
            if not nfiles:
                rows.append((1, 0, dataset, None, None))
                continue
            candidates = []
            for index, job in enumerate(jobs):
                if dataset not in job:
                    continue
                seconds = whole_job_seconds[index]
                if seconds is not None:
                    candidates.append((seconds, per_job_queue[index]))
            if not candidates:
                rows.append((1, 0, dataset, None, None))
                continue
            seconds, assigned_queue = max(candidates)
            percent = 100 * seconds / QUEUE_SECONDS[assigned_queue]
            rows.append((0, seconds, dataset, assigned_queue, percent))
        rows.sort(key=lambda row: (row[0], row[1], row[2]))

        table = Table(title="Expected max time per job")
        table.add_column("Sample", style="cyan")
        table.add_column("Expected max time per job", justify="right")
        table.add_column("Queue" if auto else "% of queue time", justify="right")
        exceeds_limit = False
        for missing, seconds, dataset, assigned_queue, percent in rows:
            if missing:
                table.add_row(dataset, "Missing", "Missing")
                continue
            exceeds_limit |= percent > threshold
            colour = (
                "red"
                if (auto and assigned_queue == "nextweek" and percent > threshold)
                or percent >= 95
                else "yellow" if percent > threshold else "green"
            )
            hours, minutes = divmod(round(seconds / 60), 60)
            queue_or_percent = assigned_queue if auto else f"{percent:.1f}%"
            table.add_row(
                dataset,
                f"[{colour}]{hours}h{minutes:02d}m[/]",
                f"[{colour}]{queue_or_percent}[/]",
            )
        Console().print(table)

        if not auto and exceeds_limit:
            Console().print(
                "Alternatively, use --queue auto to select a queue per job.",
                style="yellow",
            )
            if not click.confirm(
                f"Some jobs may not fit in the {queue} queue. Proceed anyway?",
                default=False,
            ):
                raise click.Abort()

    def prepare_jobs(self, splits):
        jobs_config = {
            "job_name": self.job_name,
            "job_dir": os.path.abspath(self.jobs_dir),
            "output_dir": os.path.abspath(self.outputdir),
            "split_by_category": self.run_options["split-by-category"],
            "config_pkl_total": f"{os.path.abspath(self.outputdir)}/configurator.pkl",
            "submission": {
                "format_version": 1,
                "executor": "condor@lxplus",
                "requires_grid_certificate": not self.run_options["ignore-grid-certificate"],
                "proxy_transfer_path": getattr(self, "x509_path", None),
                "proxy_source": (
                    None if self.run_options["ignore-grid-certificate"]
                    else "explicit" if self.run_options.get("voms-proxy") else "default"
                ),
            },
            "jobs_list": {}
        }
        return self.write_job_inputs(splits, jobs_config)

    def write_job_files(self):
        '''Write the job script, the submit files and the state file read by check-jobs'''
        abs_jobdir_path = os.path.abspath(self.jobs_dir)
        os.makedirs(f"{self.jobs_dir}/logs", exist_ok=True)
        
        self.write_job_script()
        per_job_chunksize = self.resolve_chunksizes()
        per_job_queue = getattr(
            self, "_per_job_queue", [self.run_options["queue"]] * len(per_job_chunksize)
        )
        if len(per_job_queue) != len(per_job_chunksize):
            raise ValueError("per_job_chunksize and per_job_queue must have the same length")

        # Writing the jid file as the htcondor python submission does not work in the singularity
        sub = {
            'Executable': "job.sh",
            'Error': f"{abs_jobdir_path}/logs/job_$(ClusterId).$(ProcId).out",
            'Output': f"{abs_jobdir_path}/logs/job_$(ClusterId).$(ProcId).out",
            'Log': f"{abs_jobdir_path}/logs/job_$(ClusterId).log",
            'MY.SendCredential': True,
            'MY.SingularityImage': f'"{self.run_options["worker-image"]}"',
            '+JobFlavour': '"$(QUEUE)"',
            'RequestCpus' : self.run_options['cores-per-worker'],
            'RequestMemory' : f"{self.run_options['mem-per-worker']}",
            'arguments': " ".join(self.job_arguments("$(ProcId)", "$(chunksize)", self.run_options["cores-per-worker"])),
            'should_transfer_files':'YES',
            'when_to_transfer_output' : 'ON_EXIT',
            'transfer_output_files' : '',
            'transfer_input_files' : ",".join(self.job_input_files("$(ProcId)")),
            'on_exit_remove': '(ExitBySignal == False) && (ExitCode == 0)',
            'max_retries' : self.run_options["retries"],
            'requirements' : 'Machine =!= LastRemoteHost'
        }
        sub.update(build_condor_shutdown_policy())
        if self.run_options.get("accounting-group"):
            sub['+AccountingGroup'] = f'"{self.run_options["accounting-group"]}"'

        # HTCondor inline `queue <var> from ( ... )` form: one job per item, with
        # the per-job value made available as $(chunksize) in the arguments line.
        # Single condor_submit jobs_all.sub submits everything; the items are
        # embedded directly in the sub file (no separate arglist file to manage).
        with open(f"{self.jobs_dir}/jobs_all.sub", "w") as f:
            for k, v in sub.items():
                f.write(f"{k} = {v}\n")
            f.write("queue chunksize, QUEUE from (\n")
            for cs, queue in zip(per_job_chunksize, per_job_queue):
                f.write(f"  {cs} {queue}\n")
            f.write(")\n")

        job_state = build_condor_job_state(
            per_job_chunksize,
            per_job_queue,
            self.run_options["cores-per-worker"],
            self.run_options["mem-per-worker"],
        )
        with open(f"{self.jobs_dir}/job_state.json", "w") as f:
            json.dump(job_state, f, indent=2, sort_keys=True)

        # check-jobs appends one queue row per failed job to this template.
        resubmit_sub = dict(sub)
        resubmit_sub.update({
            "Error": f"{abs_jobdir_path}/logs/job_$(ClusterId).$(PROC).out",
            "Output": f"{abs_jobdir_path}/logs/job_$(ClusterId).$(PROC).out",
            "Log": f"{abs_jobdir_path}/logs/job_$(ClusterId).$(PROC).log",
            "+JobFlavour": '"$(QUEUE)"',
            "RequestCpus": "$(CPUS)",
            "RequestMemory": "$(MEMORY)",
            "arguments": " ".join(self.job_arguments("$(PROC)", "$(CHUNKSIZE)", "$(CPUS)")),
            "transfer_input_files": ",".join(self.job_input_files("$(PROC)")),
        })
        with open(f"{self.jobs_dir}/resubmit.sub", "w") as f:
            for k, v in resubmit_sub.items():
                f.write(f"{k} = {v}\n")

    def submit_jobs(self, jobs_config):
        '''Submit the jobs to the cluster'''
        abs_jobdir_path = os.path.abspath(self.jobs_dir)
        dry_run = self.run_options.get("dry-run", False)
        if dry_run:
            print(f"Dry run, not submitting jobs. You can find all files: {abs_jobdir_path}")
            return
        idle_markers = []
        for i in range(len(self._splits)):
            marker = f"{self.jobs_dir}/job_{i}.idle"
            open(marker, "w").close()
            idle_markers.append(marker)

        print("Submitting jobs")
        try:
            result = subprocess.run(
                ["condor_submit", "jobs_all.sub"], cwd=abs_jobdir_path,
                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                check=False,
            )
        except OSError as exc:
            submit_error = str(exc)
        else:
            submit_error = "" if result.returncode == 0 else (
                f"exit code {result.returncode}: {result.stdout.strip()}")
        if submit_error:
            for marker in idle_markers:
                try:
                    os.remove(marker)
                except FileNotFoundError:
                    pass
            raise RuntimeError(
                f"condor_submit jobs_all.sub failed: {submit_error}"
            )


def get_executor_factory(executor_name, **kwargs):
    if executor_name == "iterative":
        return IterativeExecutorFactory(**kwargs)
    elif executor_name == "futures":
        return FuturesExecutorFactory(**kwargs)
    elif  executor_name == "dask":
        return DaskExecutorFactory(**kwargs)
    elif executor_name == "condor":
        return ExecutorFactoryCondorCERN(**kwargs)
