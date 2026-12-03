# REPORT: metasmith GUI run on fir (run-4-fir-lite)

## Achieved
- Installed metasmith 0.26.2 with mamba into sandbox/envs/msm_env (docs/setup/install.rst, Conda section).
- Started the web GUI on port 8094 from sandbox/metasmith_ws (docs/setup/gui.rst). All steps after that were driven through the browser tools.
- Deployed agent `quartz-fir` to ssh fir at /scratch/user/msm_e2e/run-4-fir-lite via the GUI: apptainer, slurm preset, params slurmAccount=def-account_cpu, slurmGpuAccount=def-account_gpu, gpuType=h100. Deploy succeeded (docs/setup/deployment.rst).
- engcyc_prep_references_lite: solved (84 steps), set-up run ebony-lynx-z0eaV COMPLETED (nextflow 26 succeeded, 0 failed). Note: most references came from a cache already present on scratch (see NOTE below).
- engcyc_metagenomics_lite (workflow pistachio-puma): references case kept, short case set to ncbi::sra_short_read_accession = SRR9658108, hybrid/long cases deleted, solved (112 steps), stage-and-run on quartz-fir. RESULT: FAILED (see below).
- Results collected to ./results/run-lHivn-results (191 MB, sample-level outputs, logs, run.yml). Reference databases were NOT collected (220 GB).

## Issues
- ERROR: Run pistachio-puma-lHivn failed. 71 steps succeeded, 2 failed and were ignored, so the run failed at the end. docs/workflows/engcyc_metagenomics.rst does not cover this outcome.
  - p80__das_tool: "No bins with bin-score >0.5 found" (a data outcome for SRR9658108; likely deterministic on a rerun).
  - p54__clean: CUDA out of memory on a full 81.5 GB H100 (nvidia-smi in the step log). Likely another process shared the GPU. Not retried.
- ERROR: setup run for the references completed in about one minute because most references and images were served from a cache already on the scratch home (docs/setup/deployment.rst, "Set up a workflow before its first run"). I did not verify that every reference matches a fresh download. The scratch home already contained container_images/ and task_cache/ before this session.
- AMBIGUITY: docs/setup/gui.rst does not say the "stage and run" button stays disabled until the GPU memory field is filled. The field showed "16" only as a placeholder, so I typed 16 (docs/setup/deployment.rst, GPU note).
- AMBIGUITY: docs/workflows/engcyc_metagenomics.rst says to "delete its two read rows" but does not say which rows they are. I deleted the zipped_forward and zipped_reverse file rows under read_pair.
- GUESS: collected results exclude ref-* and *_db folders because they total 220 GB (docs/setup/deployment.rst, references under results/references).
- WORKAROUND: several browser clicks timed out or hit stale refs (re-snapshot before each action); full-page snapshots exceed the output limit on workflow pages (use depth or target snapshots); the discard button needs two clicks (armed, then confirmed).
- WORKAROUND: the GUI's "+ a param" button needed a second click to show a new row.
