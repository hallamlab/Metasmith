# STEPS
1. Read docs/index.rst, docs/setup/install.rst, gui.rst, ssh.rst, deployment.rst, workflows/engcyc_metagenomics.rst. Doc: all of the above (no action).
2. Check tools: mamba, msm, docker, apptainer. Found mamba at ~/.cache/msm-e2e/bootstrap-env/bin/mamba, docker, apptainer. Doc: setup/install.rst "Conda" section.
3. Create conda env with metasmith (background, log at logs/install.log). Doc: setup/install.rst "Conda" section: `mamba create -n msm_env -c conda-forge -c bioconda -c hallamlab metasmith`. Envs placed under sandbox via conda's env dirs.
   Outcome: SUCCESS. mamba created env envs/msm_env; `msm --version` -> metasmith 0.26.4. (Mamba warnings about file:// .zst repodata are harmless fallbacks to .bz2.) Log: logs/install.log
4. Check ssh to cluster: `ssh nibi` -> l2.nibi.sharcnet, home /home/user, /scratch/user exists (drwx------ user). Doc: setup/ssh.rst. Outcome: SUCCESS.
5. Start GUI detached in workspace metasmith_ws: `msm gui --port 8093 --no-browser`. Doc: setup/gui.rst ("start it from an empty workspace folder"; "msm gui --help" for port). Outcome: server up, log logs/gui.log.
6. NOTE: one `curl -s http://127.0.0.1:8093/` run as a liveness check of the root page (HTTP 200). Not an API call; the rest of the work is via the browser tools only. (WORKAROUND-ish, disclosed.)
7. [GUI browser] SSH tab -> host nibi visible (from ~/.ssh/config). Doc: setup/gui.rst, setup/ssh.rst. SUCCESS.
8. [GUI browser] Agents -> "+ agent" -> "a remote host" -> host nibi, home /scratch/user/msm_e2e/run-4-nibi, runtime apptainer (default), nextflow preset slurm, default params slurmAccount=def-account_cpu and slurmGpuAccount=def-account_gpu, setup command "module load apptainer". Docs: setup/deployment.rst ("Additional setup commands", SLURM, GPUs sections); module list from ssh: apptainer/1.3.5 default. Doc for module load: deployment.rst note "On clusters that use environment modules".
   AMBIGUITY: setup/deployment.rst gives the slurmGpuAccount param name only in GPU prose, not as an agent param; used it since it's named there.
   AMBIGUITY: GUI "+ a param" needed two clicks each time to add a row; not a doc issue, UI quirk.
9. [GUI browser] clicked deploy. Running (log shows "starting ssh to [nibi]").
10. [GUI browser] Deploy finished: log "deployment complete relay-deployed deployed to [ssh://nibi:/scratch/user/msm_e2e/run-4-nibi]". SUCCESS.
   ERROR (GUI, minor): after deploy the default-params panel re-rendered with only slurmAccount; slurmGpuAccount had to be re-added (and two blank rows created by double-click on "+ a param"; blank row removed). Final state shows slurmAccount=def-account_cpu and slurmGpuAccount=def-account_gpu, "all changes saved".
11. [GUI browser] Workflows -> "+ workflow" -> template engcyc_prep_references_lite -> create (workflow "light-camel"). Doc: workflows/engcyc_metagenomics.rst ("Run engcyc_prep_references first"), setup/gui.rst. SUCCESS (84 steps).
12. [GUI browser] Solved plan; stage-and-run panel: agent tacky-nibi, preset slurm, clicked "stage and run" (chose over "set up" since the task says "run"). Doc: setup/gui.rst step 5 "Run it on an agent". Run task key m1iPrid8 (run NUCbs) started, state staging. SUCCESS to start.
   AMBIGUITY: setup/deployment.rst describes "set up" as the pre-run; prompt says "run" and both are in GUI. Chose "stage and run".
13. [GUI] Prep run NUCbs (m1iPrid8) completed: nxf "Execution complete", 84 steps COMPLETED, 0 failed. GUI shows completed. SUCCESS. Doc: workflows/engcyc_metagenomics.rst.
14. [GUI] Workflows -> + workflow -> engcyc_metagenomics_lite -> create (workflow "imported-corgi"). Doc: workflows/engcyc_metagenomics.rst. SUCCESS.
15. [GUI] short case: changed read_pair row type to ncbi::sra_short_read_accession, value SRR9658108; deleted zipped_forward_short_reads and zipped_reverse_short_reads rows (doc: "delete its two read rows"). Deleted hybrid and long cases (doc: "Delete each read case you have no samples for"); kept short and references. Re-solved: "solved just now", unfinished-recipe warning cleared.
   ERROR (mine, GUI): first SRA edit landed on the hybrid case's row (the hybrid case was then deleted with it); redone on the short case row.
   WORKAROUND: GUI type comboboxes append typed text; had to ctrl+a + Backspace before typing.
   AMBIGUITY: engcyc_metagenomics.rst says "delete its two read rows" without naming them; took the two zipped_*_short_reads file rows.
   Default targets kept as the template set (references case kept).
16. [GUI] stage and run: agent tacky-nibi, preset slurm -> run J7K5A (task key n679AgEk), state staging. SUCCESS to start.
- 17:35 UTC: collection done; wrote REPORT.md, CONTROL.json.
