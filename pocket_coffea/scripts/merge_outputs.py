from coffea.util import load, save
from coffea.processor import accumulate 
import click
import os, sys
from rich import print
from rich.console import Console
from rich.progress import Progress
import cloudpickle
import yaml
from pocket_coffea.utils.filter_output import compare_dict_types, get_datasets_in_output, remove_datasets_from_output
from pocket_coffea.utils.skim import save_skimed_dataset_definition
from itertools import islice
from functools import reduce
import pickle
from glob import glob
import psutil, gc
from fnmatch import fnmatch
mem_threshold = 0.5 # ~50% + memory needed to dump files, is the empirical threshold on lxplus


def filter_variables(out, patterns):
    '''Keep only the histograms in out["variables"] whose name matches one of the glob patterns.'''
    if patterns and "variables" in out:
        out["variables"] = {k: v for k, v in out["variables"].items() if any(fnmatch(k, p) for p in patterns)}
    return out


def _save_output(data, path, output_format="monolithic"):
    """Save the merged output in the requested format.

    - "monolithic": the classic single-blob coffea file (coffea.util.save).
    - "split": the per-variable format that plotting can load one variable at a
      time (pocket_coffea.utils.output_split.save_split).
    """
    if output_format == "split":
        from pocket_coffea.utils.output_split import save_split
        save_split(data, path)
    else:
        save(data, path)


def merge_group_reduction(output_files, N_reduction=5, cachedir="merge_cache", max_mem_gb=8, verbose=False, variables=None):
    with Progress() as progress:
        task1 = progress.add_task("[cyan]Merging...", total=len(output_files))
    
        def reduce_in_groups(iterable, group_size):
            result = None
            # Always work with the iterator directly, don't recreate it
            while batch := list(islice(iterable, group_size)):
                batchlen = len(batch)
                if verbose:
                    filesize = sum([os.path.getsize(f) for f in batch])/1024**3
                    print(f"File size (on disk) to load: {filesize:.3f} GB")
                loaded_batch = [filter_variables(load(f), variables) for f in batch]
                batch_acc = accumulate(loaded_batch)
                del loaded_batch, batch
                if result is None:
                    result = batch_acc
                else:
                    result = accumulate([result, batch_acc])                                   
                mem_usage = psutil.Process(os.getpid()).memory_info().rss / 1024**3
                if verbose: 
                    print(f"Current memory usage: {mem_usage:.3f} GB ({mem_usage/max_mem_gb*100:.1f}%)")
                del batch_acc
                progress.update(task1, advance=batchlen)
                if mem_usage > max_mem_gb * mem_threshold:
                    # return the result so-far, and remaining iterator
                    return result, iterable

            gc.collect()
            return result, None

        # Convert to iterator once at the beginning
        itr = iter(list(output_files))
        counter = 0
        while itr:
            result, itr = reduce_in_groups(itr, N_reduction)
            if counter==0 and itr is None:
                # Got full merge in one pass, no need to cache intermediate results
                return result
            else:
                # We are here because memory usage of "result" exceeded max_memory. Cache it on disk and start again.
                os.makedirs(cachedir, exist_ok=True)
                interm_output = f"{cachedir}/merge_{counter}.coffea"
                print(f"[green]Dumping intermediate result to {interm_output} since memory utilization of merged object exceeded {mem_threshold*100:.0f}% of {max_mem_gb:.1f} GB.[/]")
                save(result, interm_output)
                if verbose: 
                    print(f"Intermediate output size on disk: {os.path.getsize(interm_output)/1024**3:.3f} GB")
                print()
                del result
                gc.collect()
                counter += 1

    new_output_files = glob(f"{cachedir}/*.coffea")
    print(f"[green][b]Since outputs were too large to fit in memory, I created {len(new_output_files)} fragmented output files.[/] These may be moved to and merged on a high-memory machine.[/]")
    exit()

def process_failed(mark_failed, statusfile, job_dir, job_name, message="missing"):
    if mark_failed and statusfile:
        statusfilesuff = statusfile.split('/')[-1]
        os.system(f"mv {statusfile} {job_dir}/{job_name}.failed")
        print(f"[yellow]Job {job_name} {message}: {statusfilesuff} -> {job_name}.failed[/]")
    elif mark_failed:
        os.system(f"touch {job_dir}/{job_name}.failed")
        print(f"[yellow]Job {job_name} {message}: Created {job_name}.failed[/]")
    else:
        print(f"[red]Job {job_name} output is {message}[/]")

def append_configs(c1, c2):
    """
    Merges config c2 into c1. Updates dicts, extends lists, 
    and fills None values in c1 with values from c2.
    """
    for attr, v1 in vars(c1).items():
        # Skip parameters as requested
        if attr == 'parameters': continue
        
        v2 = getattr(c2, attr, None)
        
        if isinstance(v1, dict) and isinstance(v2, dict):
            v1.update(v2)
        elif isinstance(v1, list) and isinstance(v2, list):
            v1.extend(v2)
        elif v1 is None and v2 is not None:
            setattr(c1, attr, v2)
            
    return c1

def merge_outputs(inputfiles, outputfile, jobs_config=None, force=False, replace=False, N_reduction=5, max_mem_gb=None, cache_dir=None, verbose=False, skip_check=False, mark_failed=False, configurator=None, skip_initial_events_check_datasets=None, exclude_samples=None, variables=None, output_format="monolithic"):
    '''Merge coffea output files'''
    # Initialised so the "no inputs and no -jc" branch below can test it without
    # NameError (it is only assigned when a jobs_config is provided).
    job_config = None
    if replace and len(inputfiles) == 0:
        print("[red]--replace only works when merging explicit input files (not with -jc).[/]")
        exit(1)
    if jobs_config is not None:
        # check if the user provided the config file or the directory
        if not os.path.isfile(jobs_config):
            if os.path.isfile(f"{jobs_config}/jobs_config.yaml"):
                jobs_config = f"{jobs_config}/jobs_config.yaml"
            elif os.path.isfile(f"{jobs_config}/job/jobs_config.yaml"):
                jobs_config = f"{jobs_config}/job/jobs_config.yaml"

        # read the job configuration file
        print(f"Reading job configuration file {jobs_config}")
        with open(jobs_config, 'r') as f:
            job_config = yaml.safe_load(f)
        if "split_by_category" in job_config:   # Ensure back compatibility
            split_by_category = job_config["split_by_category"]
            if split_by_category:
                print("Jobs were split by category, hence will merge per category.")
        else:
            split_by_category = False
        job_dir = f'{job_config["job_dir"]}'

    if outputfile is None:
        if jobs_config is None:
            print("[red]Need to specify outputfile (-o) if no job configuration (-jc) is specified![/]")
            exit(1)
        else:
            outputfile = os.path.join(job_config['output_dir'], "output_merged.coffea")
            print(f"Setting {outputfile} as output file.")

    if os.path.exists(outputfile) and not force:
        print(f"[red]Output file {outputfile} already exists. Use -f to overwrite it.")
        exit(1)
    
    if max_mem_gb is None:
        max_mem_gb = psutil.virtual_memory().available / 1024 ** 3
        print(f"Setting max memory usage to {max_mem_gb:.1f} GB. Output will be split into smaller chunks if memory usage exceeds {mem_threshold*100:.0f}%.")
        print("[b]If you still see OOM kills, set a lower max memory with -m.[/]")
                
    # quite different behaviour in case of just files merging, or in case of merging jobs
    ninput = len(inputfiles)
    if ninput > 0:       
        print(f"[blue]Merging files into {outputfile}[/]")
        if ninput < 100:
            print(sorted(inputfiles))
        else:
            print(f"Found {ninput} output files.")

        type_mismatches = []
        # Load the reference file once instead of re-deserializing it for every
        # comparison (it was reloaded N-1 times, doubling I/O on large campaigns).
        d0 = load(inputfiles[0])
        for f in inputfiles[1:]:
            type_mismatch_found = compare_dict_types(d0, load(f))
            type_mismatches.append(type_mismatch_found)
        if any(type_mismatches):
            print("[red]Type mismatch found between the values of the input dictionaries for the following files:")
            # type_mismatches has one entry per file compared against the reference,
            # i.e. it lines up with inputfiles[1:], not the full inputfiles list
            # (indexing the full list raised IndexError).
            for f, mism in zip(inputfiles[1:], type_mismatches):
                if mism:
                    print(f"    {f}")
            raise TypeError("Type mismatch found between the values of the input dictionaries. Please check the input files.")
        
        if cache_dir is None:
            cache_dir = os.path.join(os.path.dirname(os.path.abspath(outputfile)), "merge_cache")

        if replace:
            if ninput < 2:
                print("[red]--replace needs a base file plus at least one incoming file.[/]")
                exit(1)
            base_file, incoming_files = inputfiles[0], list(inputfiles[1:])
            print(f"[blue]--replace: '{base_file}' is the base; {len(incoming_files)} "
                  f"incoming file(s) will replace overlapping datasets.[/]")
            incoming_out = merge_group_reduction(incoming_files, N_reduction=N_reduction, cachedir=cache_dir,
                                                 max_mem_gb=max_mem_gb, verbose=verbose, variables=variables)
            datasets_to_replace = get_datasets_in_output(incoming_out)
            base_out = filter_variables(load(base_file), variables)
            base_datasets = get_datasets_in_output(base_out)
            replaced = sorted(datasets_to_replace & base_datasets)
            added    = sorted(datasets_to_replace - base_datasets)
            print(f"Replacing {len(replaced)} dataset(s) already in base: {replaced}")
            if added:
                print(f"[yellow]{len(added)} incoming dataset(s) not in base (added): {added}[/]")
            remove_datasets_from_output(base_out, datasets_to_replace)
            total_out = accumulate([base_out, incoming_out])
            del base_out, incoming_out
        else:
            total_out =  merge_group_reduction(inputfiles, N_reduction=N_reduction, cachedir=cache_dir,
                                               max_mem_gb=max_mem_gb, verbose=verbose, variables=variables)

        # Explicit-file merges are NOT postprocessed by default: their inputs are
        # assumed to be already-postprocessed outputs (e.g. per-dataset merged
        # files). Postprocessing is only needed for raw job outputs, which are
        # handled by the -jc branch below. Pass -cfg explicitly to postprocess the
        # merged result with a given configurator.
        if configurator is not None:
            configurators = configurator.split(",")
            allconfigurators = None
            for cf in configurators:
                with open(cf, 'rb') as f:
                    thisconfigurator = cloudpickle.load(f)
                if allconfigurators is None:
                    allconfigurators = thisconfigurator
                else:
                    allconfigurators = append_configs(allconfigurators, thisconfigurator)

            print(f"Applying postprocessing...")
            total_out = allconfigurators.processor_instance.postprocess(total_out)
        else:
            print("No configurator specified (-cfg); merging without postprocessing.")

        _save_output(total_out, outputfile, output_format)
        print(f"[green]Output saved to {outputfile} ({output_format} format)")

    else:
        if job_config is None:
            print("[red]No input files provided nor job configuration file[/]")
            exit(1)
        jobs_list = job_config['jobs_list']
        if exclude_samples:
            excl = set(exclude_samples)
            job_samples = lambda job: {ds["metadata"]["sample"] for ds in (job.get("filesets") or {}).values()}
            kept = {n: j for n, j in jobs_list.items() if not (job_samples(j) & excl)}
            mixed = [n for n in jobs_list if n not in kept and job_samples(jobs_list[n]) - excl]
            print(f"[yellow]Excluding samples {sorted(excl)}: dropping {len(jobs_list) - len(kept)} of {len(jobs_list)} jobs.[/]")
            if mixed:
                print(f"[red]{len(mixed)} dropped job(s) also contain non-excluded samples (uniform split): {mixed}[/]")
            if not kept:
                print("[red]No jobs left after --exclude-samples.[/]")
                exit(1)
            jobs_list = kept
        alldone = True
        output_files = []
        output_files_by_category = {}

        # First check that the jobs are done
        nfailed = 0
        with Progress() as progress:
            task_ = progress.add_task("[cyan]Checking output files from jobs...[/]", total=len(list(jobs_list.keys())))
            for job_name, job in jobs_list.items():
                # Check output
                statusfile = None
                if mark_failed:                    
                    statusfiles = [fl for fl in glob(f"{job_dir}/{job_name}.*") if not fl.endswith(".sub")]
                    if len(statusfiles) > 1:
                        print(f"[red]Multiple status files found for job {job_name}: {statusfiles}")
                    elif len(statusfiles) == 0:
                        print(f"[red]No status file found for job {job_name}!")
                    else:
                        statusfile = statusfiles[0]
                if split_by_category:
                    # Listing all files with glob is slow   
                    this_job_outputs = glob(job['output_file'].replace("job_","*job_"))
                    if len(this_job_outputs) == 0:                        
                        alldone = False
                        process_failed(mark_failed, statusfile, job_dir, job_name, message="missing")
                        nfailed += 1
                    else:
                        output_files.extend(this_job_outputs)
                        for this_job_output in this_job_outputs:
                            this_category = "category" + this_job_output.split("category")[1].split("_")[0]
                            if this_category not in output_files_by_category:
                                output_files_by_category[this_category] = []
                            output_files_by_category[this_category].append(this_job_output)
                else:
                    if not os.path.exists(job['output_file']):
                        alldone = False
                        process_failed(mark_failed, statusfile, job_dir, job_name, message="missing")
                        nfailed += 1
                    elif (size := os.path.getsize(job['output_file'])) < 10:                        
                        alldone = False
                        process_failed(mark_failed, statusfile, job_dir, job_name, message=f"corrupted (size is {size:.0f} bytes)")
                        nfailed += 1
                    else:
                        output_files.append(job['output_file'])
                progress.update(task_, advance=1)

        if not alldone and not skip_check:
            print(f"[red]Not all jobs are done yet. {nfailed} jobs are incomplete. Use [i]--skip-check[/] to force merging.[/]")
            exit(1)
        if alldone:
            print(f"[green]All jobs are done[/]")
        elif skip_check:
            print(f"[yellow]All jobs are not done, but proceeding since --skip-check is True.[/]")

        noutput = len(output_files)
        if noutput < 100:
            print(output_files)
        else:
            print(f"Found {noutput} output files.")

        cloudpickle_config = job_config['config_pkl_total']
        with open(cloudpickle_config, 'rb') as f:
            configurator = cloudpickle.load(f)

        if split_by_category:
            output_file_bunches = list(output_files_by_category.values())
            suffs = list(output_files_by_category.keys())
        else:
            output_file_bunches = [output_files]
            suffs = [None]

        for this_output_files,suff in zip(output_file_bunches,suffs):
            # Output file will be renamed with suffix if this is category-split
            thisoutputfile = outputfile
            if suff:
                thisoutputfile = thisoutputfile.replace(".coffea",f"_{suff}.coffea")
            
            # Check if output exists, again because these might be category-split outputs
            if os.path.exists(thisoutputfile) and not force:
                print(f"[red]Output file {thisoutputfile} already exists. Use -f to overwrite it. Skipping.[/]")
                continue

            if suff:
                print(f"[green]Doing set: {suff}[/]")

            # Do larger files first, so that OOM kills happen early on rather than later
            this_output_files = sorted(this_output_files, key=os.path.getsize, reverse=True)

            print(f"Merging output...")
            if cache_dir is None:
                cache_dir = os.path.join(os.path.abspath(job_config['output_dir']), "merge_cache")
            if suff:
                cache_dir += f"_{suff}"
            total_output = merge_group_reduction(this_output_files, N_reduction=N_reduction, cachedir=cache_dir, max_mem_gb=max_mem_gb, verbose=verbose, variables=variables)
            
            # Since it was jobs, there was no postprocessing
            # we do it now after merging all the output
            # Apply postprocessing
            print(f"Applying postprocessing...")
            total_output = configurator.processor_instance.postprocess(total_output)

            # In case of skimming jobs save the dataset definition (like in runner)
            if configurator.save_skimmed_files:
                print(f"[blue]Saving skimmed dataset definition[/]")
                save_skimed_dataset_definition(total_output, f"{job_config['output_dir']}/skimmed_dataset_definition.json",
                                               skip_initial_events_check_datasets=skip_initial_events_check_datasets)

            # Save the output
            print(f"[green]Saving output to {thisoutputfile} ({output_format} format)...[/]")
            _save_output(total_output, thisoutputfile, output_format)

            del total_output

        print(f"[green]Done![/]")
        print(f"Now make plots with [yellow]make-plots -inp {job_config['output_dir']}[/]")

@click.command()
@click.argument(
    'inputfiles',
    required=False,
    type=str,
    nargs=-1,
)
@click.option(
    "-o",
    "--outputfile",
    required=False,
    type=str,
    help="Output file",
)
@click.option(
    "-jc",
    "--jobs-config",
    required=False,
    type=str,
    help="Job configuration file",
)
@click.option(
    "-cfg",
    "--configurator",
    required=False,
    type=str,
    default=None,
    help="Configurator files, for postprocessing *.coffea input files",
)
@click.option(
    "-n",
    "--reduction",
    required=False,
    type=int,
    default=5,
    help="Number of output files to accumulate at a time",
)
@click.option(
    "-m",
    "--max_mem_gb",
    required=False,
    type=float,
    help="Max memory (in GB) allotted to the accumulated result, after which it is dumped to disk. Use about one-fourth of available RAM, e.g. 8 for a 32GB RAM machine.",
)
@click.option(
    "-cd",
    "--cache_dir",
    required=False,
    type=str,
    default=None,
    help="Cache dir for intermediate dumps, if any",
)
@click.option(
    "-v",
    "--verbose",
    is_flag=True,
    help="Display memory consumed by objects",
)

# overwrite option
@click.option(
    "-f",
    "--force",
    is_flag=True,
    help="Overwrite output file if it exists",
)

@click.option(
    "--replace",
    is_flag=True,
    help="Treat the FIRST input file as a base: remove from it every dataset that "
         "also appears in the remaining input files, so the later files replace "
         "(instead of sum with) the base content. Use raw (un-postprocessed) outputs.",
)

@click.option(
    "-s",
    "--skip-check",
    is_flag=True,
    help="Skip checking if all jobs were complete",
)

@click.option(
    "--mark-failed",
    is_flag=True,
    help="Mark condor@lxplus job status as failed",
)

@click.option(
    "--skip-initial-events-check",
    "skip_initial_events_check_datasets",
    multiple=True,
    help="Dataset name(s) for which a mismatch between the initial events in the "
         "metadata and the cutflow is tolerated (warning instead of error). Useful "
         "when a corrupted input file had to be skipped. Repeatable.",
)

@click.option(
    "-es",
    "--exclude-samples",
    required=False,
    type=str,
    default=None,
    help="Samples to exclude from the merge (comma separated). Only with -jc: jobs "
         "whose filesets contain any of these samples are skipped.",
)
@click.option(
    "--output-format",
    type=click.Choice(["monolithic", "split"]),
    default="monolithic",
    help="Output format: 'monolithic' (classic single-blob .coffea) or 'split' "
         "(per-variable format that plotting can load one variable at a time, "
         "for low-memory plotting of large outputs).",
)
@click.option(
    "--split",
    "split_flag",
    is_flag=True,
    help="Shortcut for --output-format split.",
)

@click.option(
    "-var",
    "--variables",
    required=False,
    type=str,
    default=None,
    help="Keep only these histograms in output['variables'] (comma separated, glob patterns allowed, "
         "e.g. 'jet_pt*,nJets'). Filtering is done on each file at load time, to save memory.",
)

def main(inputfiles, outputfile, jobs_config, force, replace, reduction, max_mem_gb, cache_dir, verbose, skip_check, mark_failed, configurator, skip_initial_events_check_datasets, exclude_samples, variables, output_format, split_flag):
    '''Merge coffea output files'''
    if split_flag:
        output_format = "split"
    merge_outputs(inputfiles, outputfile, jobs_config, force, replace, reduction, max_mem_gb, cache_dir, verbose, skip_check, mark_failed, configurator, list(skip_initial_events_check_datasets),
                  exclude_samples=exclude_samples.split(",") if exclude_samples else None,
                  variables=variables.split(",") if variables else None,
                  output_format=output_format)

if __name__ == "__main__":
    main()
