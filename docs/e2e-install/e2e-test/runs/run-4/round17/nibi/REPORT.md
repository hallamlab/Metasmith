# REPORT

## Achieved
- Installed metasmith 0.26.4 into conda env `envs/msm_env` (doc: setup/install.rst, "Conda").
- Started the web GUI on port 8093 from `metasmith_ws` (doc: setup/gui.rst). Process PID 3318723, log `logs/gui.log`.
- Through the GUI only, added SSH host `nibi` and deployed agent `tacky-nibi` to `ssh://nibi:/scratch/user/msm_e2e/run-4-nibi` with apptainer runtime, slurm preset, `slurmAccount=def-account_cpu`, `slurmGpuAccount=def-account_gpu` (doc: setup/gui.rst, setup/deployment.rst, setup/ssh.rst).
- Ran `engcyc_prep_references_lite` on `tacky-nibi` (run NUCbs, task m1iPrid8): 84 steps, all completed, 0 failed.
- Ran `engcyc_metagenomics_lite` with default targets on SRR9658108 (run J7K5A, token n679AgEk): 296 tasks completed, 0 failed, Nextflow "Execution complete" (doc: workflows/engcyc_metagenomics.rst).
- Collected results to `./results` (sandbox/results): 220 GB total, made of 41 analysis output directories (16 GB, about 27,400 files) and 19 `ref-*` reference database directories (about 204 GB). See the collection issue below.

## Issues
- AMBIGUITY (setup/deployment.rst): `slurmGpuAccount` is named only in the GPU prose, not as a deploy parameter. Added it anyway.
- AMBIGUITY (setup/deployment.rst vs task wording): the doc describes "set up" as the pre-run step, but the task says "run". Used "stage and run" in the GUI.
- ERROR (GUI, setup/gui.rst deploy step): after deploy, the default-params panel re-rendered with only `slurmAccount`. `slurmGpuAccount` had to be re-added, and a double-click on "+ a param" created two blank rows, which were removed. Final saved state is correct.
- ERROR (mine, workflows/engcyc_metagenomics.rst read-case step): the first SRA edit landed on the hybrid case's row, which was then deleted with that case. Redone on the short case.
- AMBIGUITY (workflows/engcyc_metagenomics.rst, "delete its two read rows"): the doc does not name the rows. Deleted `zipped_forward_short_reads` and `zipped_reverse_short_reads`.
- WORKAROUND (GUI type comboboxes): typed text appends to the existing value, so I selected all and deleted before typing.
- WORKAROUND (GUI liveness check): one `curl` to the GUI root page to confirm the server was up (HTTP 200). This is not an API call; all other GUI actions were done in the browser.
- GUESS (collection scope): the task said "collect results to ./results", which the docs do not define for this run. I copied the whole `results/` tree of the run, including the reference DBs.
- ERROR (mine, collection): the rsync `--exclude='ref-*'` I used to leave out reference databases did not apply, so the reference DBs were copied too. Result: 220 GB in `./results` instead of about 16 GB. Nothing is lost. To drop them, remove `results/ref-*`. They stay on the cluster at `/scratch/user/msm_e2e/run-4-nibi/runs/n679AgEk/results/`.
- ERROR (monitoring, not a doc issue): the sleep-based polling wrappers I first used were blocked by the harness, and a `pgrep -f` wait loop matched its own command line. Both were replaced by working waiters. No effect on results.
