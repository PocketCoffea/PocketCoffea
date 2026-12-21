import logging
import numpy as np
import awkward as ak

# Track trigger names already reported as missing so the warning is not emitted
# once per chunk (this module is imported once per worker process).
_missing_trigger_warned = set()


def remove_trigger_prefix(name, prefix):
    '''Remove `prefix` from the start of a trigger `name`.

    This is a genuine prefix removal: `str.lstrip(prefix)` must NOT be used because
    it strips any leading character contained in `prefix` (a character set), which
    silently mangles trigger names, e.g. ``"HLT_TkMu50".lstrip("HLT_")`` -> ``"kMu50"``.
    '''
    return name[len(prefix):] if name.startswith(prefix) else name


def apply_trigger_mask(events, triggers_to_apply, year, invert=False, trigger_type="HLT"):
    '''Computes the HLT/L1 trigger mask doing the OR of all the triggers in the list
    '''
    trigger_mask = np.zeros(len(events), dtype="bool")
    assert trigger_type in ["HLT", "L1"], "trigger_type must be HLT or L1"
    events_trigger= getattr(events, trigger_type)

    for trigger in triggers_to_apply:
        # Special treatment for Ele32 in 2017
        if (year == "2017" or year == "2017_v15") and (
            (trigger == 'Ele32_WPTight_Gsf_L1DoubleEG')
            & ('Ele32_WPTight' not in events_trigger.fields)
        ):
            # Electron TrigObj filter bit of 1e (32_L1DoubleEG_AND_L1SingleEGOr):
            # bit 10 (1024) in NanoAODv9, bit 11 (2048) in NanoAODv15, where the
            # 2e filter bit was split into two legs and the following bits shifted by one
            ele32_filter_bit = 2048 if year == "2017_v15" else 1024
            flag = (
                ak.sum(
                    (events.TrigObj.id == 11)
                    & ((events.TrigObj.filterBits & ele32_filter_bit) == ele32_filter_bit),
                    axis=1,
                )
                > 0
            )
            trigger_mask = trigger_mask | (events_trigger[trigger] & flag)
        else:
            if trigger in events_trigger.fields:
                trigger_mask = trigger_mask | events_trigger[trigger]
            else:
                # A requested trigger is not present in this NanoAOD file. This can be
                # legitimate (trigger menu evolution across eras / NanoAOD versions) but
                # is also how a mistyped or mangled trigger name would silently vanish
                # from the OR, so surface it loudly (once per name per worker).
                key = (trigger_type, year, trigger)
                if key not in _missing_trigger_warned:
                    _missing_trigger_warned.add(key)
                    logging.warning(
                        f"[triggers] {trigger_type} path '{trigger}' (year {year}) not found "
                        f"in events.{trigger_type} fields; it is skipped in the trigger OR. "
                        f"Check the trigger name if this is unexpected."
                    )

    if invert:
        trigger_mask = ~trigger_mask
    return trigger_mask


def get_trigger_mask_byprimarydataset(events, trigger_dict, year, isMC, primaryDatasets=None, invert=False, trigger_prefix="HLT_"):
    '''Computes the HLT/L1 trigger mask

    The function reads the triggers configuration and create the mask.
    For MC the OR of all the triggers is performed.
    For DATA only the corresponding primary dataset triggers are applied.
    if primaryDataset param is passed, the correspoding triggers are applied, both
    on DATA and MC.

    :param events: Awkward arrays
    :param key: Key of the triggers config
    :param year: year of the dataset
    :param isMC: MC/data
    :param primaryDatasets: default None. Overwrite the configuration and applied the specified
                            list of primary dataset triggers both on MC and data
    :param invert: Invert the mask, returning which events do not path ANY of the triggers
    :param trigger_prefix: Prefix of the triggers in the events, can be HLT_ or L1_
    :returns: the events mask.
    '''
    cfg = trigger_dict[year]
    # If is MC
    triggers_to_apply = []
    if primaryDatasets:
        # if primary dataset is passed, take all the requested trigger
        for pd in primaryDatasets:
            triggers_to_apply += [remove_trigger_prefix(t, trigger_prefix) for t in cfg[pd]]
    else:
        if isMC:
            # If MC take the OR of all primary datasets
            for pd, trgs in cfg.items():
                triggers_to_apply += [remove_trigger_prefix(t, trigger_prefix) for t in trgs]
        else:
            # If Data take only the specific pd
            triggers_to_apply += [remove_trigger_prefix(t, trigger_prefix) for t in cfg[events.metadata["primaryDataset"]]]

    # trigger_prefix is "HLT_" or "L1_"; stripping the single trailing "_" is unambiguous.
    return apply_trigger_mask(events, triggers_to_apply, year, invert=invert, trigger_type=trigger_prefix.rstrip("_"))


##############################
## Trigger object matching

# Values of `TrigObj.id` identifying the type of a NanoAOD trigger object. They are
# set in CMSSW's PhysicsTools/NanoAOD/python/triggerObjects_cff.py and are the same
# in NanoAOD v9, v12 and v15 (only BoostedTau was added, from v12 on). This is NOT
# true for `TrigObj.filterBits`, whose meaning changes with the NanoAOD version.
TRIGGER_OBJECT_IDS = {
    "Jet": 1,
    "MET": 2,
    "HT": 3,
    "MHT": 4,
    "FatJet": 6,
    "Electron": 11,
    "Muon": 13,
    "Tau": 15,
    "Photon": 22,
    "BoostedTau": 1515,
}


def get_trigger_object_ids(trigger_object_id):
    '''Convert a trigger object type to the list of the corresponding `TrigObj.id` values.

    :param trigger_object_id: a name of `TRIGGER_OBJECT_IDS` (e.g. `"Jet"`), a
        `TrigObj.id` value (e.g. `1`), or a list of them. None means any type.
    :returns: list of int, or None
    '''
    if trigger_object_id is None:
        return None
    if not isinstance(trigger_object_id, (list, tuple)):
        trigger_object_id = [trigger_object_id]
    ids = []
    for i in trigger_object_id:
        if isinstance(i, str):
            if i not in TRIGGER_OBJECT_IDS:
                raise ValueError(
                    f"Unknown trigger object type `{i}`, available: {list(TRIGGER_OBJECT_IDS)}"
                )
            i = TRIGGER_OBJECT_IDS[i]
        ids.append(int(i))
    return ids


def trigger_object_matching_mask(objects, trigger_objects, dr_max=0.5, trigger_object_id=None):
    '''Per-object trigger matching: True for the objects with at least one trigger
    object within `dr_max`.

    The matching is not unique: two objects can be matched to the same trigger
    object. Unlike `pocket_coffea.lib.deltaR_matching.object_matching`, which builds
    unique one-to-one pairs, this only flags each object as matched or not.

    :param objects: offline objects (e.g. `events.JetGood`)
    :param trigger_objects: trigger objects (e.g. `events.TrigObj`)
    :param dr_max: maximum deltaR between an object and a trigger object
    :param trigger_object_id: type of the trigger objects to consider, see
        `get_trigger_object_ids` (None: all the trigger objects)
    :returns: boolean array with the same structure as `objects`
    '''
    ids = get_trigger_object_ids(trigger_object_id)
    if ids is not None:
        id_mask = ak.zeros_like(trigger_objects.id, dtype=bool)
        for i in ids:
            id_mask = id_mask | (trigger_objects.id == i)
        trigger_objects = trigger_objects[id_mask]
    return ak.any(objects.metric_table(trigger_objects) < dr_max, axis=-1)


def get_trigger_object_matching_mask(
    events,
    collection,
    dr_max=0.5,
    trigger_object_id=None,
    min_matched="all",
    trigger_collection="TrigObj",
):
    '''Event mask of the trigger object matching of the objects of `collection`.

    :param events: events
    :param collection: name of the offline collection to match (e.g. `JetGood`)
    :param dr_max: maximum deltaR between an object and a trigger object
    :param trigger_object_id: type of the trigger objects to consider, see
        `get_trigger_object_ids` (None: all the trigger objects)
    :param min_matched: `"all"` requires every object of `collection` to be matched
        (events with no objects pass); an integer N requires at least N matched objects.
    :param trigger_collection: name of the collection of trigger objects
    :returns: boolean array with one entry per event
    '''
    matched = trigger_object_matching_mask(
        events[collection], events[trigger_collection], dr_max, trigger_object_id
    )
    if min_matched == "all":
        return ak.all(matched, axis=1)
    return ak.sum(matched, axis=1) >= min_matched
