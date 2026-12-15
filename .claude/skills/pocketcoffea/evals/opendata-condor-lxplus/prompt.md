---
tags: [skill-creator]
max_turns: 30
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit, Bash]
---

I have a working PocketCoffea config (config.py + workflow.py in ~/work/zmumu on AFS) for 2016 UL NanoAODv9 CMS Open Data read from root://eospublic.cern.ch. It runs fine locally with --test. Now I want to run it on lxplus with condor@lxplus in 20 jobs, with the .coffea outputs in my EOS area /eos/user/x/xyz/zmumu/, and then get data/MC plots. I don't have a grid certificate. Write the exact commands, any run-options file I need, and a short explanation of each step to run_on_lxplus.md. Don't run anything.
