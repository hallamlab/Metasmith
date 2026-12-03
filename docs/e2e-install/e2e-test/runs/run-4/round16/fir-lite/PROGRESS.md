# PROGRESS (final)
- [x] Install metasmith 0.26.2 into envs/msm_env (install.log)
- [x] GUI on port 8094: PID 2639513, log sandbox/gui.log, workspace sandbox/metasmith_ws. Still running.
- [x] Agent macho-fir deployed to ssh://fir:/scratch/user/msm_e2e/run-4-fir-lite
- [x] Setup run engcyc_prep_references_lite (workflow shrewd-impala, run I8YA8, task U3QhuEEA): completed, 26/26 tasks succeeded, 26 reference dirs on fir.
- [ ] engcyc_metagenomics_lite on SRR9658108: BLOCKED. Workflow apricot-muskrat solves only with 'unfinished recipe' warning on zipped_forward/reverse_short_reads; GUI disables stage-and-run. No run submitted.
- [x] Partial results copied to sandbox/results (setup run logs, nxf report, lineage, reference list).
Not mine, do not touch: msm gui on port 8092 (PID 1549267); java nextflow PID 36553 on fir (started ~12:12 MST, owner user).
Next (if resumed): decide how the lite template should treat the zipped_* rows for an SRA input (see REPORT).
