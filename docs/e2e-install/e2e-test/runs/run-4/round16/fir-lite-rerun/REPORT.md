# REPORT

## Achieved
- Installed metasmith 0.26.2 with the conda/mamba command from docs/setup/install.rst into envs/msm_env.
- Started the web GUI on http://127.0.0.1:8094 from metasmith_ws (docs/setup/gui.rst) and drove it through the browser tools only (no curl/python against the API).
- Deployed agent `beige-fir` to ssh://fir:/scratch/user/msm_e2e/run-4-fir-lite (apptainer, slurm preset, slurmAccount=def-account_cpu, slurmGpuAccount=def-account_gpu, gpuType=h100).
- Ran engcyc_prep_references_lite as a setup run (run U3QhuEEA): 25/25 tasks completed, "Execution complete".
- Ran engcyc_metagenomics_lite (short case with SRA run SRR9658108, hybrid and long cases removed, references case kept, default targets): run HzbOPiKC, 211 tasks COMPLETED, 0 errors, "Execution complete".
- Collected 49 sample-level result files (152 MB) to ./results (see scope note below).

## Issues
- ERROR: GUI launched via `mamba run -n msm_env msm gui` crashed after compiling libraries with "PackageNotFoundError: No package metadata was found for werkzeug" (docs/setup/gui.rst, Web GUI). Worked around by running envs/msm_env/bin/msm directly. (WORKAROUND)
- WORKAROUND: The GUI setup-commands textarea joined a two-line script into one line ("#!/bin/bash module load apptainer"), which would not load the module. Replaced it with "module load apptainer" (docs/setup/deployment.rst, "Additional setup commands" / apptainer note).
- AMBIGUITY: docs/workflows/engcyc_metagenomics.rst describes the SRA edit ("change its read_pair row's type ... delete its two read rows") without saying which case tab holds which row. The template has short/hybrid/long/references cases in one recipe view, and I first edited the hybrid case's row by mistake. I reverted it and then edited the short case. (AMBIGUITY)
- ERROR (own mistake, corrected): the SRR value was first typed into the zipped_reverse row, and the discard buttons first clicked the parent-chip "x" rather than the row discard. Both were fixed and the row removed after the two-step confirm. Final workflow verified in the GUI screenshot.
- GUESS: The stage-and-run GPU memory field was empty; I entered 16 GB, the plan's largest GPU ask, not the actual memory of one fir H100. Docs (docs/setup/deployment.rst, GPU section) say to enter the memory of one GPU on the target. (GUESS)
- GUESS: "Collect the results" was interpreted as the sample-level outputs (annotation-*, binning-*, sequences-*, taxonomy-*, viromics-*, given.csv, _metadata). The reference copies (ref-*, *_db, about 219 GB) were excluded because they are cached on the agent home. Full results remain on fir at runs/HzbOPiKC/results.
- AMBIGUITY: The "set up" button only shows "fetch ~168 GB?" on a second click (docs/setup/deployment.rst says it asks again when the size is large, without showing the wording). Confirmed it.
- Monitors armed on gui.log expired without events. Their filters were too narrow to catch the Nextflow completion line on fir, so I checked fir directly via ssh instead (docs do not cover monitoring; no doc section).
- Note: another run's GUI (port 8092, sandbox run-4-fir) was already running on this machine; I did not touch it.
