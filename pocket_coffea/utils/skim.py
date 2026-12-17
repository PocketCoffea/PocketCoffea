import os
import logging
import pathlib
import shutil
import json
import awkward as ak
from typing import Any, Dict, List, Optional


def is_rootcompat(a):
    """Is it a flat or 1-d jagged array?"""
    t = ak.type(a)
    if isinstance(t, ak._ext.ArrayType):
        if isinstance(t.type, ak._ext.PrimitiveType):
            return True
        if isinstance(t.type, ak._ext.ListType) and isinstance(
            t.type.type, ak._ext.PrimitiveType
        ):
            return True
    return False


def _coffea_derived_fields(events):
    """Flat names (``Collection_field``) of the fields that coffea's NanoAODSchema
    computes from the branches when it reads a file: the global index (``...G``) of
    every cross-reference and the nested and special indices built from them, such as
    ``Jet_genJetIdxG`` and ``GenPart_distinctParentIdxG``; from coffea 2025 also the
    constant fields it adds (``Jet_charge`` = 0, ...) and the aliases
    (``CorrT1METJet_pt`` for ``CorrT1METJet_rawPt``, when the original is in
    ``events``). They are not branches of the input, some are slow to compute, and
    coffea builds them again when the skim is read, so they are not written."""
    from coffea.nanoevents import NanoAODSchema

    def present(name):
        collection, _, field = name.partition("_")
        return collection in events.fields and field in events[collection].fields

    return (
        {name + "G" for name in NanoAODSchema.all_cross_references}
        | set(NanoAODSchema.nested_items)
        | set(NanoAODSchema.nested_index_items)
        | set(NanoAODSchema.special_items)
        | set(getattr(NanoAODSchema, "full_like_items", {}))
        | {alias for alias, original in getattr(NanoAODSchema, "alias_items", {}).items() if present(original)}
    )


def _cache_keys(events):
    """Keys of the lazy-array caches of ``events`` (awkward 1; none otherwise)."""
    return {key for cache in (getattr(events, "caches", None) or []) for key in cache.keys()}


def _drop_new_cache_entries(events, keys_before):
    """Remove from the caches of ``events`` the arrays read since ``keys_before``.

    NanoEvents caches every branch it reads for the whole chunk, before the skim
    mask is applied. Without this, every branch written to the skim would stay in
    memory at the size of the input chunk for the rest of the processing. A branch
    that is needed later is read again."""
    for cache in getattr(events, "caches", None) or []:
        for key in [k for k in cache.keys() if k not in keys_before]:
            cache.pop(key, None)


def uproot_writeable(events):
    """Restrict to columns that uproot can write compactly, without the fields
    coffea computes (see ``_coffea_derived_fields``). The arrays read for this are
    released from the events' cache after each collection."""
    derived = _coffea_derived_fields(events)
    cached = _cache_keys(events)
    out = {}
    # None at the end releases the arrays of the last collection too
    for bname in list(events.fields) + [None]:
        _drop_new_cache_entries(events, cached)
        if bname is None:
            break
        if events[bname].fields:
            b = {
                n: ak.packed(ak.without_parameters(events[bname][n]))
                for n in events[bname].fields
                if f"{bname}_{n}" not in derived and is_rootcompat(events[bname][n])
            }
            if not b:
                # A collection whose fields are all option/union typed (e.g. a
                # derived collection built with ak.mask/pad_none/concatenate)
                # has no ROOT-writable content, and ak.zip({}) raises IndexError.
                logging.warning(
                    f"uproot_writeable: skipping branch '{bname}': no ROOT-compatible field"
                )
                continue
            out[bname] = ak.zip(b)
        else:
            out[bname] = ak.packed(ak.without_parameters(events[bname]))
    return out


def copy_file(
    fname: str,
    localdir: str,
    location: str,
    subdirs: Optional[List[str]] = None,
):
    subdirs = subdirs or []
    xrd_prefix = "root://"
    pfx_len = len(xrd_prefix)
    xrootd = False
    if xrd_prefix in location:
        try:
            import XRootD
            import XRootD.client

            xrootd = True
        except ImportError as err:
            raise ImportError(
                "Install XRootD python bindings with: conda install -c conda-forge xroot"
            ) from err
    local_file = (
        os.path.abspath(os.path.join(localdir, fname))
        if xrootd
        else os.path.join(localdir, fname)
    )
    merged_subdirs = "/".join(subdirs) if xrootd else os.path.sep.join(subdirs)
    destination = (
        f"{location}/" + merged_subdirs + f"/{fname}"
        if xrootd
        else os.path.join(location, os.path.join(merged_subdirs, fname))
    )

    if xrootd:
        copyproc = XRootD.client.CopyProcess()
        copyproc.add_job(local_file, destination, force=True)
        copyproc.prepare()
        status, response = copyproc.run()
        if status.status != 0:
            raise Exception(status.message)
        del copyproc
    else:
        dirname = os.path.dirname(destination)
        if not os.path.exists(dirname):
            pathlib.Path(dirname).mkdir(parents=True, exist_ok=True)
        shutil.copy(local_file, destination)
        assert os.path.isfile(destination)
    pathlib.Path(local_file).unlink()


def read_skimmed_file(path: str, isMC: bool):
    '''Return (num_entries, sum of genWeight or None) of the Events tree at
    `path` (local or root://). A file shorter than the end recorded in its
    ROOT header (fEND) is a truncated copy. Any error (missing, truncated or
    corrupted file) returns None so that the caller reprocesses the chunk.
    The sum is ak.sum of genWeight, as export_skimmed_chunk computes it, so
    it has the same type (float32 for NanoAOD): merge-outputs refuses to
    merge outputs whose sum_genweights_skimmed types differ.'''
    import uproot
    try:
        with uproot.open(path) as f:
            if f.file.source.num_bytes < f.file.fEND:
                raise OSError(f"truncated: {f.file.source.num_bytes} < fEND={f.file.fEND} bytes")
            tree = f["Events"]
            sumw = ak.sum(tree["genWeight"].array()) if isMC else None
            return tree.num_entries, sumw
    except Exception as err:
        logging.info(f"read_skimmed_file: cannot read {path}: {err}")
        return None


def apply_skim_sumgenweights_override(accumulator, filesets):
    '''Override `accumulator['sum_genweights']` and
    `accumulator['sum_signOf_genweights']` from the authoritative dataset-level
    totals embedded in the dataset metadata at skim time.

    Background: when a skim drops every event of an input chunk, that chunk's
    contribution to the original sum_genweight is lost from the per-chunk
    reconstruction in `BaseProcessorABC.process` (the
    ``sum(skimRescaleGenWeight * genWeight)`` line that runs only on surviving
    events), because no ROOT file is written for the empty chunk. To recover it,
    the skim job persists the **pre-skim** dataset-level total into the new
    dataset JSON via `save_skimed_dataset_definition`; we read it back here and
    replace the (possibly under-counted) reconstructed total before
    `rescale_sumgenweights` runs.

    No-op when the dataset is not flagged `isSkim` or when the metadata
    doesn't carry the new fields — older skim outputs continue to use the
    per-chunk reconstruction.

    Returns the list of datasets whose totals were overridden, for logging.
    Kept dependency-free (stdlib only) so it can be unit-tested without the
    heavy executor / omegaconf stack.
    '''
    overridden = []
    sum_gw = accumulator.get("sum_genweights", {})
    sum_signof = accumulator.get("sum_signOf_genweights", {})
    for dataset in list(sum_gw.keys()):
        if dataset not in filesets:
            continue
        meta = filesets[dataset].get("metadata", {})
        if meta.get("isSkim") not in (True, "True", "true"):
            continue
        changed = False
        if "sum_genweights" in meta:
            sum_gw[dataset] = float(meta["sum_genweights"])
            changed = True
        if "sum_signOf_genweights" in meta and dataset in sum_signof:
            sum_signof[dataset] = float(meta["sum_signOf_genweights"])
            changed = True
        if changed:
            overridden.append(dataset)
    return overridden


def save_skimed_dataset_definition(processing_out, fileout, check_initial_events=True,
                                   skip_initial_events_check_datasets=None):
    '''Build the skimmed dataset JSON from a (merged) processing output.

    By default the number of initial events in the dataset metadata must match
    the ``cutflow["initial"]`` count for every dataset, otherwise an exception
    is raised (some input chunk was lost). ``skip_initial_events_check_datasets``
    is a list of dataset names for which this mismatch is tolerated: a warning is
    printed instead of raising, which is useful when a corrupted input file had
    to be skipped on purpose. ``check_initial_events=False`` disables the check
    entirely for all datasets.
    '''
    skip_initial_events_check_datasets = set(skip_initial_events_check_datasets or [])
    datasets_info = {}
    datasets_metadata = processing_out["datasets_metadata"]["by_dataset"]
    # Pre-skim totals computed in BaseProcessorABC.process() *before* the skim mask, so
    # they correctly include every input chunk — including the ones whose events were
    # entirely cut by the skim and produced no ROOT file. Carrying these into the new
    # dataset metadata lets the downstream postprocess recover correct cross-section
    # normalisation even when some input chunks are dropped entirely.
    sum_genweights_total = processing_out.get("sum_genweights", {})
    sum_signOf_genweights_total = processing_out.get("sum_signOf_genweights", {})
    # Now add the files
    inconsistent = []
    for key in datasets_metadata.keys():
        # We first check that the total number of initial events
        # corresponds to the initial number of the events in the metadata
        # to check if we are not missing any event
        nmeta = int(datasets_metadata[key]["nevents"])
        ncutflow = processing_out["cutflow"]["initial"][key]
        if check_initial_events and nmeta != ncutflow:
            msg = f"{key}: metadata nevents={nmeta}, cutflow initial={ncutflow}, missing={nmeta - ncutflow} ({(nmeta - ncutflow) / nmeta * 100:.3f}%)"
            if key in skip_initial_events_check_datasets:
                print(f"WARNING: Inconsistent number of initial events, but the check was explicitly skipped for it. {msg}")
            else:
                print(f"ERROR: Inconsistent number of initial events. {msg}")
                inconsistent.append(key)

        if key in inconsistent:
            continue
        if key not in processing_out["skimmed_files"]:
            # No chunk of this dataset passed the skim: no files to list
            print(f"WARNING: dataset {key} has 0 skimmed events, it is not written to {fileout}")
            continue
        # Count the remaining events
        datasets_info[key] =  {
            "metadata": datasets_metadata[key],
            "files": processing_out["skimmed_files"][key]
        }
        datasets_info[key]["metadata"]["isSkim"] = "True"
        datasets_info[key]["metadata"]["nevents"] = str(sum(processing_out["nskimmed_events"][key]))
        skim_efficiency = processing_out["cutflow"]["skim"][key] / processing_out["cutflow"]["initial"][key]
        datasets_info[key]["metadata"]["skim_efficiency"] = str(skim_efficiency)

        # Authoritative pre-skim totals — survive zero-event chunks because they were
        # accumulated before the skim mask in base.py::process().
        if key in sum_genweights_total:
            datasets_info[key]["metadata"]["sum_genweights"] = float(sum_genweights_total[key])
        if key in sum_signOf_genweights_total:
            datasets_info[key]["metadata"]["sum_signOf_genweights"] = float(sum_signOf_genweights_total[key])

    if inconsistent:
        raise Exception(f"Inconsistent number of initial events in the output of the skimming processing for {len(inconsistent)} dataset(s): {inconsistent}. "
                        f"Pass them with --skip-initial-events-check to merge-outputs to tolerate the mismatch.")

    # Save the json
    with open(fileout, "w") as f:
        json.dump(datasets_info, f, indent=4)
