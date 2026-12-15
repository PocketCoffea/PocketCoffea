---
tags: [skill-creator]
max_turns: 30
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

In my PocketCoffea analysis I need a data-driven fake-lepton weight: for events in the category 'CR_fake' of the DATA_Muon sample (and also the MC samples), multiply by a fake factor read from a correctionlib json params/fakerate.json, keyed by lepton pt and abs eta of LeptonGood[0], with a 'stat' and a 'closure' up/down variation. Write the weight code in a file custom_weights.py and show me exactly what to change in my existing Configurator to use it and get the systematic templates.
