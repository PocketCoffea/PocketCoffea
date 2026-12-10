---
type: llm
focus: trace
weight: 1
---

For the DATA_Muon templates the answer uses data subsamples (passthrough cut) that each carry a ratio weight FF_shift/FF_nominal in a bysample block, or explicitly cites tests/test_full_configs/test_custom_weights/config_weights_data_subsamples.py; it does not rely on a custom second HistManager or other untested internals
