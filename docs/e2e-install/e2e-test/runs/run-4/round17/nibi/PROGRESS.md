# PROGRESS
Done: metasmith 0.26.4 installed in envs/msm_env (conda/mamba, setup/install.rst). ssh nibi works.
Running: GUI `msm gui --port 8093 --no-browser` from sandbox/metasmith_ws, detached. Log: logs/gui.log. Check PID with: pgrep -f "msm gui --port 8093".
Next: drive GUI via browser tools: add ssh host nibi / agent home /scratch/user/msm_e2e/run-4-nibi, slurm account def-account_cpu, gpu account def-account_gpu. Then prep references (lite), then metagenomics lite with SRR9658108.
Running: GUI deploy of agent tacky-nibi (browser). Next: confirm deployed; then workflows.
DONE: agent tacky-nibi deployed to nibi (apptainer, slurm preset). Next: Workflows tab -> engcyc_prep_references_lite setup run.
RUNNING: prep_references_lite run NUCbs (task m1iPrid8) on agent tacky-nibi via GUI. Monitor in GUI Runs tab. Next: metagenomics_lite with SRR9658108 after it completes.
- 10:43 run NUCbs (m1iPrid8): staging DONE, executing started (GUI Runs tab).
- monitor bkf84n7xm: polls squeue/nextflow on nibi every 2 min (10-min windows; re-arm if needed).
- 10:55 NUCbs still running (executing). Monitor be9wl6fs6 re-armed. Nextflow procs on nibi login node were 3 at 03:45 UTC (log timestamps).
- 11:06 autonomous tick: NUCbs still running; only buildLabelTransferLandmarks Slurm job RUNNING; NF procs=2. Monitor re-armed.
- 11:46 (cluster EST 06:46): NUCbs/m1iPrid8 progressing, not stuck. Slurm job 29016436 (buildLabelTransferLandmarks) finished earlier; now login-node downloads RUNNING: p01 downloadUniRef50DB, p10 downloadInterProScanDB, p09 downloadKofamDB, p11 downloadGtdbDB. Log: /scratch/user/msm_e2e/run-4-nibi/runs/m1iPrid8/_metasmith/logs.latest/nxf.log
- Next: when NUCbs completes in GUI, start metagenomics_lite (SRR9658108) via GUI on agent tacky-nibi, slurm preset.
- 13:19 (cluster 08:19 EST): prep run NUCbs COMPLETED. Next: engcyc_metagenomics_lite with SRR9658108 via GUI on tacky-nibi slurm.
- 06:25 metagenomics_lite run J7K5A (task n679AgEk) STARTED on tacky-nibi slurm, staging. Prep run NUCbs COMPLETED earlier. Next: monitor J7K5A, then collect results to ./results.
- 14:35 UTC: J7K5A (n679AgEk) still running; 3 slurm jobs active (bakta, virsorter2, gtdbtk). Checked nxf.log; no FAILED tasks as of check. Next: sleep and re-check, then collect results.
- 14:35 UTC: armed monitor blid3d99m on J7K5A (n679AgEk), polls nxf.log every 5 min for 'Execution complete'/failure. Foreground sleep is blocked; use Monitor. Next: on DONE, collect results/ to ./results.
- 14:40 UTC: J7K5A still running. 288 COMPLETED, 0 FAILED; slurm 29022686 bakta, 29022748 virsorter2, 29023678 gtdbtk RUNNING. Monitor blid3d99m armed. Next: on DONE collect results.
- 14:45 UTC: J7K5A 293 COMPLETED, 0 FAILED; only bakta job 29022686 still RUNNING. Monitor blid3d99m expired; re-armed as bz2yrygvr. Next: on DONE collect results.
- 14:50 UTC: stopped noisy monitor bz2yrygvr. Background bash biqgilwl0 waits silently until nxf 'Execution complete'/failed, then prints counts. Last: 293 COMPLETED, 0 FAILED, bakta RUNNING.
- 08:09 (cluster 10:09): n679AgEk at 293 steps, no failures. Only bakta_noncoding (Slurm 29022686, node c581, 4cpu/32G, 8h limit) RUNNING for ~81 min; its task log silent since 08:48 (not necessarily stuck; bakta ncRNA search can be long). Waiting; if it hits 8h limit it will fail (TIMEOUT).
- 15:29 UTC: J7K5A COMPLETE: 296 COMPLETED, 0 FAILED, 'Execution complete'. Collecting non-ref-* results (16G) to sandbox/results via rsync -L; ref-* DBs (~203G) left on cluster at runs/n679AgEk/results (WORKAROUND/choice).
- 08:31 n679AgEk COMPLETE (296 steps, 0 failed). Collecting results via rsync to sandbox/results (log logs/collect.log; OUTPUTS_DONE then ALL_DONE).
- 15:40 UTC: rsync collect still running (bazp1ob6j), do not start second copy.
- 15:50 UTC: rsync to results/ running (pid check via pgrep -x rsync); waiter boadsq7dx.
- 17:35 UTC: DONE. rsync finished; results/ = 220G (41 analysis dirs 16G + 19 ref-* 204G; exclude failed). REPORT.md and CONTROL.json written (action done). GUI still running on 8093.
