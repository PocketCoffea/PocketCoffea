"""Per-object random numbers that depend only on the event and on the object.

The numbers come from a correctionlib ``hashprng`` node, as the JER smearing
(``JERSMEAR_SCHEMA`` in ``lib/jets.py``) and the Run 3 muon smearing
(the ``RandomSmearing`` node of the MUO file, see ``lib/muon_scale_and_resolution.py``)
already do. An object gets the same number whatever chunk, file, skim or entry range it
is read from, and whatever other objects or events surround it.

The node hashes a stream number (so that two corrections do not share numbers), the event
number, the luminosity block, and the eta and phi of the object.
"""
import functools

import awkward as ak
import numpy as np
from correctionlib.schemav2 import Correction, CorrectionSet
from scipy.special import ndtr

# One stream per correction that draws numbers. Never change or reuse a value: it would
# change every number drawn for that correction.
STREAMS = {
    "electron_smearing": 1,
    "muon_rochester": 2,
}

OBJECT_RANDOM_SCHEMA = {
    "name": "ObjectRandomNormal",
    "description": "Standard normal number, deterministic in the event and the object",
    "inputs": [
        {"name": "stream", "type": "int", "description": "entropy source: which correction draws"},
        {"name": "event", "type": "int", "description": "entropy source"},
        {"name": "luminosityBlock", "type": "int", "description": "entropy source"},
        {"name": "eta", "type": "real", "description": "entropy source"},
        {"name": "phi", "type": "real", "description": "entropy source"},
    ],
    "output": {"name": "rnd", "type": "real"},
    "version": 1,
    "data": {
        "nodetype": "hashprng",
        "inputs": ["stream", "event", "luminosityBlock", "eta", "phi"],
        # "normal" is correctionlib's portable implementation; "stdnormal" and "stdflat"
        # depend on the C++ standard library.
        "distribution": "normal",
    },
}


@functools.lru_cache(maxsize=None)
def _get_evaluator():
    cset = CorrectionSet(schema_version=2, corrections=[Correction.model_validate(OBJECT_RANDOM_SCHEMA)])
    return cset.to_evaluator()[OBJECT_RANDOM_SCHEMA["name"]]


def object_normal(event, luminosity_block, eta, phi, stream):
    """Standard normal number for each object, as a flat numpy array in the order of
    ``ak.flatten(eta)``.

    ``event`` and ``luminosity_block`` have one entry per event; ``eta`` and ``phi`` are
    jagged, one list of objects per event. ``stream`` is a key of ``STREAMS``.
    """
    counts = ak.to_numpy(ak.num(eta))
    # The event number is passed as an integer array: a float64 array loses the event
    # number above 2**31 in correctionlib's int input.
    event_flat = np.repeat(ak.to_numpy(event).astype(np.uint64), counts)
    lumi_flat = np.repeat(ak.to_numpy(luminosity_block).astype(np.uint64), counts)
    eta_flat = ak.to_numpy(ak.flatten(eta)).astype(np.float64)
    phi_flat = ak.to_numpy(ak.flatten(phi)).astype(np.float64)
    stream_flat = np.full(len(eta_flat), STREAMS[stream], dtype=np.int64)
    return np.asarray(
        _get_evaluator().evaluate(stream_flat, event_flat, lumi_flat, eta_flat, phi_flat)
    )


def object_uniform(event, luminosity_block, eta, phi, stream):
    """Uniform number in (0, 1) for each object: the normal CDF of ``object_normal``."""
    return ndtr(object_normal(event, luminosity_block, eta, phi, stream))
