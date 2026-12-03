# REPORT

## Achieved
- Installed metasmith 0.26.2 with the documented mamba command into `envs/msm_env` (`install.log`).
- Started the web GUI with `msm gui --port 8094 --no-browser` from `metasmith_ws` and drove it through the browser tools only (no HTTP API calls, no Python).
- Deployed agent `macho-fir` to `ssh://fir:/scratch/user/msm_e2e/run-4-fir-lite` through the GUI: remote host fir, apptainer, `module load apptainer` in setup commands, preset slurm, params slurmAccount=def-account_cpu, slurmGpuAccount=def-account_gpu, gpuType=h100. Deploy completed.
- Ran the setup for `engcyc_prep_references_lite` through the GUI (run I8YA8, task U3QhuEEA). Nextflow reports 26 succeeded, 0 failed. Note 37 of 38 outputs were served from the agent's existing shard cache, so most of the 168 GB was not downloaded in this run.
- NOT achieved: `engcyc_metagenomics_lite` on SRR9658108 was not run. The GUI would not launch it (see the blocker below). Nothing was produced for the sample. `./results` holds only the setup run's logs, reports and reference list.

## Blocker
- The SRA short-read plan for `engcyc_metagenomics_lite` solves only with the warning "solved from an unfinished recipe: sequences::zipped_reverse_short_reads has no path; sequences::zipped_forward_short_reads has no path", and the GUI then disables stage-and-run. Fixing it needs a decision from you on the template (see AMBIGUITY 3).

## Issues (one line each)
- AMBIGUITY (docs/workflows/engcyc_metagenomics.rst, SRA bullet): "delete its two read rows" was followed literally in the short case. Those rows are the zipped_forward/zipped_reverse rows, and the library has no transform that produces them from an SRA accession (getSraShortReads produces sequences::short_reads). The GUI then reports the unfinished recipe. Deleting the references-case zipped rows as well gave "no plan" (unreachable sequences::assembly).
- AMBIGUITY (docs/setup/gui.rst, step 4 "Solve"): the plan showed "not solved" with "nothing can make this" on every env::*.env row until an agent was chosen in the run panel. Only then did solve succeed. The doc does not say the agent must be chosen first.
- AMBIGUITY (docs/setup/deployment.rst, SLURM section): the doc says fir needs gpuType=h100. The GUI's GPU memory field asked for the memory of one GPU. I did not run the step, so the value I typed (80 GB) is a GUESS; it was never submitted.
- GUESS (docs/setup/deployment.rst, setup_commands): `module load apptainer` as the setup command on fir. The doc gives it only as an example. Deploy succeeded with it.
- GUI STATUS (docs/setup/gui.rst, step 5): the setup run showed "completed" after about 2 minutes while a Nextflow process was still listed on fir. Checking the run's own logs showed it had finished (nxf.log "Workflow completed", 26 succeeded). The java process I first saw was another user's process, not ours. No error.
- WORKAROUND: a background shell chain wrote my GUI log one directory above the sandbox for a moment. Moved nothing; the log was already in the sandbox and the GUI served normally.
- NOTE: an unrelated `msm gui` (port 8092, run-4-fir sandbox) and a nextflow java process (fir, PID 36553) are running under the same accounts. I left both alone.
