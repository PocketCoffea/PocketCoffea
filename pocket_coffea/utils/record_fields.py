"""Set several fields of an awkward record array at once.

Every ``array[name] = value`` (and every ``ak.with_field``) rebuilds the record from all its
fields, which takes milliseconds for the events or the jets whatever the number of events.
Setting N fields one by one rebuilds it N times; the functions here rebuild it once and give
the same result, including the order of the fields.

Only with awkward 1: the batched version uses its internals. With awkward 2, where setting a
field is about 15 times faster, the fields are set one by one with the public API.
"""
import awkward as ak

_AWKWARD1 = ak.__version__.startswith("1.")


def with_fields(array, fields):
    """Same as calling ``ak.with_field(array, value, name)`` for each item of ``fields``.

    ``array`` is not modified.
    """
    if not fields:
        return array
    if not _AWKWARD1:
        for name, value in fields.items():
            array = ak.with_field(array, value, name)
        return array
    values = list(fields.values())
    behavior = ak._util.behaviorof(array, *values)
    base = ak.to_layout(array, allow_record=False)
    whats = [ak.to_layout(value, allow_record=False, allow_other=True) for value in values]
    if not all(isinstance(what, ak.layout.Content) for what in whats):
        # scalars or partitioned arrays: leave them to awkward
        for name, value in fields.items():
            array = ak.with_field(array, value, name)
        return array
    keys = [k for k in base.keys() if k not in fields]

    def set_in_record(inputs):
        record = inputs[0]
        if not isinstance(record, ak.layout.RecordArray):
            return None  # go down one level, to the records
        out = ak.layout.RecordArray(
            [record[k] for k in keys] + list(inputs[1:]),
            keys + list(fields),
            parameters=record.parameters,
        )
        return lambda: (out,)

    # as in ak.with_field, with several values instead of one
    out = ak._util.broadcast_and_apply(
        [base, *whats], set_in_record, behavior, right_broadcast=False, pass_depth=False
    )
    return ak._util.wrap(out[0], behavior)


def set_fields(array, values):
    """Same as ``array[name] = value`` for each item of ``values``, in order, in place.

    A name is either a field (``"Jet"``) or a field of a nested record (``"Electron.pt"``).
    """
    if not values:
        return
    if not _AWKWARD1:
        for name, value in values.items():
            array[tuple(name.split(".")) if "." in name else name] = value
        return
    # top-level field -> [its value before the nested fields are set, nested fields to set]
    new = {}
    for name, value in values.items():
        top, _, nested = name.partition(".")
        entry = new.pop(top, None)  # a field that is set again moves to the end
        if not nested:
            entry = [value, {}]
        else:
            if entry is None:
                entry = [array[top], {}]
            entry[1].pop(nested, None)
            entry[1][nested] = value
        new[top] = entry
    out = with_fields(array, {top: with_fields(base, nested) for top, (base, nested) in new.items()})
    # what ak.Array.__setitem__ does after ak.with_field
    array._layout = out.layout
    array._caches = ak._util.find_caches(out.layout)
    array._numbaview = None
