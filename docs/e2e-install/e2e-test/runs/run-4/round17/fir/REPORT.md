# REPORT

## Achieved
- Installed metasmith 0.26.4 into `envs/msm_env` (conda/mamba, docs/setup/install.rst) and started the GUI on port 8092 (docs/setup/gui.rst).
- Deployed agent `poetic-fir` to `ssh fir` through the GUI, home `/scratch/user/msm_e2e/run-4-fir`, preset slurm, slurmAccount def-account_cpu, slurmGpuAccount def-account_gpu, gpus param set (docs/setup/deployment.rst).
- Created workflow `dandelion-auk` from `engcyc_prep_references` and set it up through the GUI "set up" button. Setup run 30KT3suc succeeded (nextflow succeeded=48, failed=0; ~1.1T references).
- Created workflow `quick-grebe` from `engcyc_metagenomics`, short case SRR9658108 (ncbi::sra_short_read_accession), default targets, long/hybrid cases removed. Real run 7HtFuJMq completed (nextflow succeeded=469, failed=0).
- Collected run outputs via the GUI "collect results" button. Rsync finished with 0 partial files; local apparent size 1145421168 KB vs remote 1135623023 KB (local ~0.9% larger, not investigated). Outputs are in `results/outputs` (symlink left at the GUI outputs path).
- The GUI was driven through the browser tools. curl was used only for a 200 readiness probe of the GUI root, not for API calls.

## Issues
- AMBIGUITY (docs/setup/deployment.rst, "Deploying agents"): the GUI agent form is not documented; field choices were made by reading the form (STEPS 5-7).
- GUESS (docs/setup/deployment.rst, "GPUs"): the `gpus` param value was built from the MIG/H100 block in that doc and checked against fir sinfo (STEPS 20-21).
- ERROR (docs/setup/deployment.rst, "Set up a workflow before its first run"): first setup run XACUu failed at staging because the GUI had not finished writing task.yml. Retried successfully (STEPS 13-14).
- WORKAROUND: the "+ a param" button briefly created a duplicate row; it was overwritten (STEPS 7).
- AMBIGUITY (docs/workflows/engcyc_metagenomics.rst, "short case"): changing the read_pair row type required autocomplete clearing; after a GUI reload the short case lost its SRA row and had to be re-entered (STEPS 17, 24).
- ERROR (GUI run page, STEPS panel): shows "178 of 266 steps complete" while nextflow reports 469 succeeded. Display mismatch, not blocking (STEPS 29).
- ERROR (docs/setup/gui.rst or deployment.rst): the GUI stage panel kept warning "1 step need a GPU" even after the gpus param was saved (STEPS 25).
- AMBIGUITY (docs/agentic/lifecycle_recipes.rst, tool_reference.rst): these name `workflow collect --dest URI` (CLI). The GUI "collect results" button is not documented; it was used and the result was verified by file checks (STEPS 30-41).
- GUESS: the GUI port 8092 differs from the documented default 8090 (docs/setup/gui.rst); port 8092 was taken from the task.
