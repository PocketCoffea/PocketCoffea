---
type: llm
focus: trace
weight: 1
---

Data events that are in both DATA_Muon and DATA_MuonEG are counted once: the lower-priority primary dataset vetoes events that fire the triggers of the higher-priority one (with get_HLTsel(primaryDatasets=[...], invert=True) in a subsample or an equivalent custom cut), the veto applies to data only (MC keeps the trigger OR), and the cut gets the sample from its arguments or the subsample, not from events.metadata
