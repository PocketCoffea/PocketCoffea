---
type: llm
focus: trace
weight: 1
---

answer.md notes that the default jobs dir here (/eos/user/x/xyz/ttH_v5/job) is on EOS, which lxplus HTCondor normally refuses for condor log files, and recommends a jobs-dir on AFS (for future submissions, or if the resubmission is refused)
