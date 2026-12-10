---
type: llm
focus: trace
weight: 1
---

config.py registers every local module it imports (workflow and any custom cut module) with cloudpickle.register_pickle_by_value, and builds every params/datasets path from os.path.dirname(os.path.abspath(__file__))
