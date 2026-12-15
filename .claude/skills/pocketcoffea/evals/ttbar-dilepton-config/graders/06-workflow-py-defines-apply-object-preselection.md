---
type: llm
focus: trace
weight: 1
---

workflow.py defines apply_object_preselection and count_objects that create every collection used by cuts, weights and histograms (including BJetGood and the n-counts such as nBJetGood/nJetGood needed by count cuts and sf_btag), and it never reads self.events.metadata
