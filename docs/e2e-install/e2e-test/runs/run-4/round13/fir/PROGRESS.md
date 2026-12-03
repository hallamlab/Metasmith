# PROGRESS
- install DONE (msm_env, metasmith 0.26.2). GUI on 8092 (logs/gui.pid, logs/gui.log).
- agent illustrious-fir DEPLOYED to ssh://fir:/scratch/user/msm_e2e/run-4-fir.
- workflow orange-crayfish = engcyc_prep_references, solved (130 steps, ~861 GB). Setup run RUNNING: GUI run tM7uB, cluster runs/ekrKC9dy. 41 reference dirs done so far (01:03 MST). Monitor bfynrmub6 polls it.
- NEXT: when setup completes (GUI tM7uB done), create engcyc_metagenomics workflow (default targets, SRA SRR9658108 on short-read row), run on illustrious-fir, then collect results to ./results.
- notes: GUI snapshot on workflow page is huge; use find/screenshot. Form text fields need browser_type. gpuType warning in setup log (AMBIGUITY).
- 01:28 MST: resumed. Setup run ekrKC9dy still running; SLURM job 6802441 buildGanon2DB running; 41 ref dirs. GUI server PID 1289567 alive.
- 01:37: setup ekrKC9dy still running (buildGanon2DB job 6802441, 41 ref dirs, no errors).
