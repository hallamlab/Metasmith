# STEPS
1. Command: mamba create -y -n msm_env -c conda-forge -c bioconda -c hallamlab metasmith
   Doc: docs/setup/install.rst, section "Installation > Conda" (no doc for mamba path; env dirs confirmed inside sandbox via mamba info)
   outcome: OK. env msm_env at sandbox/envs/msm_env, metasmith v0.26.2. ERROR-free.
2. Command: mkdir -p metasmith_ws && cd metasmith_ws && nohup setsid msm gui --port 8094 --no-browser > gui.log 2>&1 &
   Doc: docs/setup/gui.rst "Web GUI" (start from empty workspace folder); port 8094 from task prompt (gui.rst says default 8090; --port per msm gui --help)
3. Command: cd metasmith_ws && nohup setsid mamba run -n msm_env msm gui --port 8094 --no-browser > gui.log 2>&1 &
   outcome: ERROR. GUI compiled libraries then crashed: "PackageNotFoundError: No package metadata was found for werkzeug" (werkzeug 3.1.9 IS installed in env). Likely mamba-run wrapper issue. Retrying with env binary directly.
4. Command: nohup setsid envs/msm_env/bin/msm gui --port 8094 --no-browser > gui.log 2>&1 & (in metasmith_ws)
   Doc: docs/setup/gui.rst. Workaround: call env binary directly instead of mamba run.
   outcome: OK. GUI serving http://127.0.0.1:8094 (HTTP 200). Log: metasmith_ws/gui.log
5. Browser: navigate to http://127.0.0.1:8094/ via mcp__browser__browser_navigate (GUI usage per docs/setup/gui.rst; steps: ssh host, agent, data, plan, run).
6. GUI: clicked host 'fir' in SSH tab host list (docs/setup/gui.rst step 1-2 flow; ssh.rst). Outcome: pending.
7. GUI: clicked SSH tab, host fir shown (read-only native config, ok). Next: Agents tab to deploy. Outcome: OK.
8. GUI: Agents tab > '+ agent' (docs/setup/deployment.rst 'Agents can also be deployed to remote machines through SSH'; gui flow). Outcome: pending.
9. GUI: created agent 'beige-local' (default name) via + agent; selecting 'a remote host' tab. Plan: rename later? no. Config: host fir, home /scratch/user/msm_e2e/run-4-fir-lite, runtime apptainer, preset slurm (deployment.rst SLURM + Container Runtime). Outcome: pending.
10. GUI: beige-local -> 'a remote host' = fir; home=/scratch/user/msm_e2e/run-4-fir-lite; runtime apptainer (default); preset slurm; setup commands 'module load apptainer' (deployment.rst fir/Sockeye note; verified module apptainer/1.3.5 exists on fir). Next: default params slurmAccount=def-account_cpu, slurmGpuAccount=def-account_gpu, gpuType=h100 (deployment.rst SLURM). Outcome: pending.
10b. GUI: agent renamed to beige-fir automatically when remote host+home set. Set preset slurm and setup commands (refs changed after snapshot; re-snapshotted). Outcome: pending.
10c. GUI: preset set to slurm; setup commands filled. Clicking '+ a param' to add slurmAccount, slurmGpuAccount, gpuType (deployment.rst SLURM section). Outcome: pending.
10d. GUI: param slurmAccount=def-account_cpu added. Setup commands: the textarea joined lines into one line '#!/bin/bash module load apptainer' which would NOT load the module; replaced with 'module load apptainer' (WORKAROUND, the GUI textbox is single-line-ish). Outcome: pending.
10e. GUI: params slurmAccount=def-account_cpu, slurmGpuAccount=def-account_gpu (deployment.rst SLURM: slurmGpuAccount). Next gpuType=h100 (deployment.rst: fir needs gpuType). Outcome: pending.
10f. GUI: gpuType=h100 param added. Params now: slurmAccount, slurmGpuAccount, gpuType. Note: the param 'name' fields were auto-filled from earlier ones (display quirk). Next: the 'slurmGpuAccount' entry seems to show name field filled correctly; verify and click deploy. Outcome: pending.
11. GUI: clicked 'deploy' on beige-fir (docs/setup/deployment.rst 'Agents can also be deployed to remote machines through SSH'). Outcome: pending.
11b. Deploy running in GUI (log: 'deploying agent version [0.26.2] ... staged [msm]'). Params verified in GUI: gpuType=h100, slurmAccount=def-account_cpu, slurmGpuAccount=def-account_gpu. Outcome: pending.
11c. Deploy finished: 'deployment complete relay-deployed deployed to ssh://fir:/scratch/user/msm_e2e/run-4-fir-lite'. Outcome OK.
12. GUI: clicked Workflows tab to find engcyc_prep_references_lite (docs/setup/gui.rst steps 1-5; workflows/engcyc_metagenomics.rst). Outcome: pending.
11c. Deploy finished: 'deployment complete ... deployed to ssh://fir:/scratch/user/msm_e2e/run-4-fir-lite'. Outcome OK.
12. GUI: Workflows tab (docs/setup/gui.rst). Outcome: pending.
13. GUI: Workflows > '+ workflow' > template 'engcyc_prep_references_lite' (task prompt; docs/workflows/engcyc_metagenomics.rst: lite variants; deployment.rst 'Set up a workflow before its first run'). Outcome: pending.
13b. Solving started in new-workflow dialog (create button disabled until solved). Outcome: pending.
13c. Solved; clicked 'create' to make workflow engcyc_prep_references_lite. Outcome: pending.
13d. Workflow created: 'spectral-pug' (URL #workflows/spectral-pug). Next: plan view, then run setup on agent beige-fir. Outcome: OK.
14. GUI: workflow spectral-pug (engcyc_prep_references_lite) shows 'not solved'; clicked 'solve' (gui.rst step 4 'Solve'). Outcome: pending.
14b. Solve succeeded: plan 'success', 84 steps, setup ~168 GB references + 12 images. Next: find 'set up' / stage-and-run on agent beige-fir. Outcome: pending.
15. GUI: in 'stage and run' panel selected agent beige-fir and preset slurm (gui.rst step 5; deployment.rst setup run). Next: 'set up' button. Outcome: pending.
16. GUI: clicked 'set up' on engcyc_prep_references_lite (deployment.rst 'Set up a workflow before its first run'; docs say size confirmation may appear). Outcome: pending.
16b. 'set up' asks confirmation 'fetch ~168 GB?' (deployment.rst: button asks again when size is large). Clicked confirm. Outcome: pending.
16c. Re-did agent/preset selection (page reload reset them), clicked 'set up' again -> should show 'fetch ~168 GB?' confirm. Outcome: pending.
16d. Clicked 'fetch ~168 GB?' confirm to launch engcyc_prep_references_lite setup run on beige-fir (slurm). Outcome: pending.
17. Monitoring setup run spectral-pug-hRaYO in GUI (Runs tab). Waiting.
17b. Armed Monitor on metasmith_ws/gui.log for setup run failures/completion (10 min window; re-arm as needed). Outcome: pending.
17c. Setup run hRaYO (U3QhuEEA) in staging/launching, relay started on fir login1. Outcome: running.
17d. Monitor expired with no events. Checked fir directly: setup run U3QhuEEA finished 'Execution complete' at 15:33 MST, 25/25 tasks COMPLETED (cache hits; results/references 219G on agent home). GUI run hRaYO shows 'completed'. Outcome: OK (SUCCESS).
   Note: the Monitor filter was too narrow to match the log's 'Execution complete' line; I checked directly instead of re-arming.
18. GUI: Workflows > '+ workflow' > template engcyc_metagenomics_lite (task: default targets, SRR9658108; docs/workflows/engcyc_metagenomics.rst SRA steps: change read_pair type to ncbi::sra_short_read_accession, delete the 2 read rows). Outcome: pending.
18b. Selected template engcyc_metagenomics_lite in new-workflow dialog. Next: create, then edit SRA input. Outcome: pending.
18c. Created workflow devout-grebe (engcyc_metagenomics_lite). Outcome: OK.
18d. In devout-grebe short case, attempting read_pair row type -> ncbi::sra_short_read_accession (docs/workflows/engcyc_metagenomics.rst SRA bullet). Then value SRR9658108, delete zipped forward/reverse rows. Outcome: pending.
18e. Typed type 'ncbi::sra_short_read_accession' into read_pair type input (submit). Outcome: pending.
18f. Screenshot showed that row belongs to the HYBRID case (sample hybrid_1, with long_reads), not short. Reverted its type to sequences::read_pair. Next: select the 'short' tab and find its read_pair row. Outcome: pending.
18g. Reverted hybrid read_pair OK. Set the SHORT sample's read_pair (short_1, ref e16663) type to ncbi::sra_short_read_accession. Next: value SRR9658108, delete its zipped_reverse/zipped_forward rows. Outcome: pending.
18h. Picked option ncbi sra_short_read_accession from dropdown for short_1 read_pair row (e16663). Outcome: pending.
18i. Typed SRR9658108 into short_1 read_pair value textbox (e16685). Next: delete the zipped forward/reverse read rows of short_1. Outcome: pending.
18j. MISTAKE: SRR was typed into zipped_reverse row (e16685) instead of the SRA accession row. Fix: set SRA accession row value (e16653, was 'short_1') to SRR9658108; delete zipped_reverse (discard e16687) and zipped_forward (discard e16719) rows per docs. Outcome: pending.
18k. Set accession row value to SRR9658108. Discarded zipped_forward (e16719) and zipped_reverse (e16687) rows of short_1. Outcome: pending verification.
18l. Discard buttons need a 2-step confirm (x then check). Confirmed zipped_reverse discard e16687. Next zipped_forward e16719 (2-step). Outcome: pending.
18m. Discarded zipped_forward row (2-step). short case now: read_pair->SRA accession SRR9658108, zipped rows removed. Next: delete hybrid, long cases (docs: delete each read case with no samples; keep short and references). Outcome: pending.
18n. Removed hybrid case and then long case (no samples in them). Kept short and references. Outcome: checking.
19. Clicked 'solve' for devout-grebe (short + references cases). Outcome: pending.
19b. Solve success for devout-grebe: plan 112 steps, setup ~168 GB refs, 45 images. Next: stage and run on beige-fir with slurm preset. Outcome: pending.
20. Stage panel: agent beige-fir and slurm already selected. GPU memory field was empty (placeholder 16); entered 16 (the plan's largest GPU ask, per the GUI hint; gui/deployment docs say enter memory of one GPU on the agent — fir H100 has 80 GB, 16 chosen as the plan ask; GUESS). Next: stage and run. Outcome: pending.
21. Clicked 'stage and run' for devout-grebe on beige-fir (slurm, GPU 16). Outcome: pending.
21b. Run started in GUI: devout-grebe-rYuGo (URL #runs/devout-grebe/devout-grebe-rYuGo). Monitoring. Outcome: pending.
22. Monitor bqjs4cwfi expired with no events; checking run directly on fir.
23. Scheduled autonomous tick: checking metagenomics run HzbOPiKC on fir.
23b. Run HzbOPiKC: 169 tasks COMPLETED, 0 errors, still running (interproscan_motifs on slurm). Outcome: running; re-check later.
24. Autonomous tick: checking run HzbOPiKC on fir.
24b. HzbOPiKC: 209 tasks COMPLETED, 0 errors, no completion line yet. Outcome: running.
25. Autonomous tick: checking run HzbOPiKC on fir.
25b. HzbOPiKC still 209 completed, 0 errors; nxf.log updated 16:58 MST, jobs running (bakta_noncoding, gtdbtk) and pending. Active, not stalled.
26. Autonomous tick: checking run HzbOPiKC on fir.
26b. Run HzbOPiKC: 'Execution complete', 211 COMPLETED, 0 errors. Next: collect results. Outcome: pending.
27. Collect results: copying sample-level outputs (annotation-*, binning-*, sequences-*, taxonomy-*, viromics-*, given.csv, _metadata; 152 MB) from fir run HzbOPiKC/results into ./results. EXCLUDED ref-* and *_db (reference DBs, ~219 GB, already cached on agent home). Decision: GUESS on what 'results' means; documented. Outcome: pending.
27b. Copied 152 MB sample-level results to ./results (40 entries). Verifying contents.
28. Wrote REPORT.md and CONTROL.json (action=done). Goal met: install, GUI, deploy, setup run, metagenomics run, results collected.
