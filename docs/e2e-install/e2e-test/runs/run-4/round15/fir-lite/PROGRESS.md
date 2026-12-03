# PROGRESS
Done: read PROMPT.md, docs/setup/{install,gui,deployment,ssh}.rst, docs/workflows/engcyc_metagenomics.rst, docs/tutorials/remote_agent.rst.
Running: nothing.
Next: install metasmith via mamba into sandbox envs (docs/setup/install.rst "Conda" section).
- install: mamba create msm_env (detached) PID 1544049 log logs/install.log
- install DONE: metasmith 0.26.2 in envs/msm_env
- GUI: msm gui --port 8094 (PID 1546995, cwd sandbox/metasmith_ws, log logs/gui.log)
- browser tools loaded; next: navigate to GUI
- GUI agent quartz-local created (local defaults); now configuring remote host fir
- agent quartz-fir configured (fir, scratch home, slurm preset). Next: default params slurmAccount/slurmGpuAccount/gpuType=h100, then deploy
- params: slurmAccount set; adding slurmGpuAccount=def-account_gpu and gpuType=h100 next
- agent quartz-fir params entered (slurmAccount, slurmGpuAccount, gpuType=h100). Next: verify, then deploy via GUI
- deploying quartz-fir via GUI deploy button (step 17)
- DEPLOYED quartz-fir to fir OK. Next: Workflows tab -> engcyc_prep_references_lite -> set up (setup run) -> wait; then engcyc_metagenomics_lite with SRR9658108 on slurm
- creating workflow from engcyc_prep_references_lite template (step 20)
- workflow ebony-lynx (prep_lite) SOLVED 84 steps. Next: select agent quartz-fir + slurm, click set up
- SETUP RUN (engcyc_prep_references_lite) started via GUI: run ebony-lynx-z0eaV, task U3QhuEEA, on agent quartz-fir (fir). Status: staging at last check. Local GUI PID 1546995 must stay up. Workflow dir: metasmith_ws/workflows/ebony-lynx/runs/ebony-lynx-z0eaV
- Next: poll GUI Runs tab / check fir; when setup completes, create engcyc_metagenomics_lite workflow, sample SRR9658108, run on quartz-fir.
- setup run z0eaV state=launching at 06:39; Monitor armed on run.yml state
- setup z0eaV now RUNNING; waiting for completion
- SETUP DONE (z0eaV completed, nextflow 26 ok/0 failed, fast because cache pre-existed on scratch). Next: GUI engcyc_metagenomics_lite with SRR9658108 on quartz-fir.
- workflow pistachio-puma (engcyc_metagenomics_lite) created; editing cases: delete hybrid+long, short=SRR9658108
- pistachio-puma: short case set to SRR9658108 (SRA); references kept; next solve + stage/run on quartz-fir slurm
- RUN 2 (metagenomics_lite SRR9658108): pistachio-puma-lHivn started via GUI; monitor run.yml
- lHivn now RUNNING; waiting for completion
- lHivn FAILED (2 ignored steps: das_tool data-no-bins, clean CUDA OOM). Next: collect partial results to ./results, write REPORT/CONTROL.
- DONE: REPORT.md and CONTROL.json written. Metagenomics run failed; partial results in ./results/run-lHivn-results.
