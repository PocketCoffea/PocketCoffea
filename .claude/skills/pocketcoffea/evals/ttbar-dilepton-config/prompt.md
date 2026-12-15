---
tags: [skill-creator]
max_turns: 30
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

I'm starting a ttbar dilepton analysis on 2022_postEE with PocketCoffea. Can you write me the config.py and workflow.py? Samples: TTTo2L2Nu and DYJetsToLL as MC, and DATA_MuonEG + DATA_Muon for data (dataset jsons will be in datasets/ttbar_2022_postEE.json and datasets/data_2022_postEE.json). Select exactly 2 opposite-sign leptons (e or mu) and >=2 jets, use the IsoMu24 / Ele30_WPTight_Gsf / Mu8Ele23 triggers, categories ee, emu, mumu each split into 1b and >=2b. I want the JES/JER and the electron scale-smearing shape systematics plus pileup, lepton SF and btag SF weight systematics. Histograms of leading lepton pt, jet multiplicity, mll.
