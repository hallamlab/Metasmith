# PROGRESS (updated 15:50 MST 2026-11-29)

DONE
- Install (mamba env envs/msm_env, metasmith 0.26.4), GUI on port 8092 (PID 1003272, log logs/gui.log).
- Agent poetic-fir deployed to fir (home /scratch/user/msm_e2e/run-4-fir), gpus + slurm params set.
- Setup run 30KT3suc (GUI u1hSi, workflow dandelion-auk = engcyc_prep_references) SUCCEEDED.
- Metagenomics run 7HtFuJMq (GUI HqiPm, workflow quick-grebe = engcyc_metagenomics, short case SRR9658108, default targets) COMPLETED: nxf succeeded=469 failed=0.

RUNNING
- GUI collect rsync still running at 18:15 MST, outputs 852G of ~1.1T. Completion watch running (background).

NEXT
- When rsync exits: verify outputs complete (sizes match fir, no .partial), then place it at sandbox/results (mv within same FS, or copy).
- Write REPORT.md + CONTROL.json.

ISSUES (see STEPS.md)
- GUI STEPS panel count '178 of 266' vs nxf 469 succeeded (display issue).
- Earlier: setup launched before task.yml written (race); short-case rows reverted after reload; GPU warning persisted in stage panel.

UPDATE 19:50 MST
- Collect rsync PID 1185261 still running (local outputs 1.1T). Background wait b0qlybzbn reports when it exits.
- Monitor/wait tasks are only watchers; the rsync itself is detached from them.
- After exit: verify (no .partial, remote size match), then move outputs to sandbox/results, write REPORT.md + CONTROL.json.
- Collect rsync exited 19:54; outputs moved to sandbox/results/outputs (symlink at GUI path).
DONE: REPORT.md and CONTROL.json written.
