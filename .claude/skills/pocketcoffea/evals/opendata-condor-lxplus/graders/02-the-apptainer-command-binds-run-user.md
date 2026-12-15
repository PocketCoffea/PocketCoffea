---
type: llm
focus: trace
weight: 1
---

The apptainer command binds /run/user/$(id -u) (the Kerberos cache) in addition to /afs, /cvmfs and /eos, so that /eos/user is readable inside the container
