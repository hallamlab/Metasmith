# REPORT (2026-11-28, 22:50 MST)

## Achieved
- Installed metasmith 0.26.2 from the docs (conda env envs/msm_env) and started the GUI on port 8092 (`msm gui --port 8092`, PID 1549267, still alive).
- Deployed agent `victorious-fir` through the GUI to `ssh fir`, home /scratch/user/msm_e2e/run-4-fir, SLURM with def-account_cpu / def-account_gpu.
- Ran `engcyc_prep_references` through the GUI (run `onhoh`): COMPLETED, about 802 GB of references on fir.
- Ran `engcyc_metagenomics`, default targets, SRA SRR9658108 as the short-read case, through the GUI (run `kApcR1nw`, workflow `handsome-taipan`). **Not finished.** The Nextflow driver is alive on fir. The only remaining job, Slurm 6974262 (`nf-p177__gtdbtk_de_novo`), has written no log output since 13:30 on 11-28 (about 9 h). It is still RUNNING on node fc30460 and its Slurm limit ends 2026-11-30 13:28. I did not cancel it, because that would discard about 9 h of compute and needs your decision.
- Partial collect: `msm workflow collect agents/victorious-fir.yml kApcR1nw --dest ./results` exited 0. ./results holds 111 entries (24 GB) from the run as of about 18:07. This is partial output; the final annotation and taxonomy tables are not all present.

## Issues
- ERROR (GUI, docs/workflows/engcyc_metagenomics.rst case removal): "remove case" removed the wrong case ("short" instead of "hybrid") because the locator did not match. I deleted that draft workflow (whimsical-frigatebird) and recreated it.
- ERROR (GUI, docs/setup/deployment.rst "Set up a workflow"): I accidentally created a duplicate workflow (tactful-sawfly) and launched it as run gOccA. The launch was refused by PID.lock, but its staging rewrote kApcR1nw's workflow.params.yml and workflow.gpu.json. The live Nextflow had already loaded its config, so the run is unaffected. gOccA also FAILED earlier, and I did not clean it up.
- GUESS (docs/setup/deployment.rst, fir gpuType note): set gpuType=h100 on the agent.
- GUESS (docs/setup/deployment.rst, run params): GPU memory was blank. I typed 80 GB for handsome-taipan (one H100) and 16 GB for the duplicate. The live run's config carries the 80 GB value.
- AMBIGUITY (docs/agentic/tool_reference.rst, `workflow collect AGENT TASK`): the CLI rejected the agent name (FileNotFoundError) and accepted only the agent YAML path, agents/victorious-fir.yml.
- WORKAROUND: used the agent YAML path for the collect above.
- ERROR (workflow failures, reported as "Error is ignored" by Nextflow): p74 ganon2 OOM-killed (exit 247); p149 amrfinderplus and p152 deeparg exited 1 with "results carries none of ..." (possibly no hits in this sample, not verified); p191 interproscan_pfam reported a shard/ID mismatch ("553 of 553 rows for ORF ids not in this shard's FASTA"), which may be a workflow bug. p88 clean exited 140 once and was retried successfully.
- ERROR (stalled job, no doc covers it): Slurm 6974262 gtdbtk_de_novo has been silent for about 9 h. Options for you: wait for it, or cancel it so Nextflow retries or fails it. Cancelling would also cut the remaining steps that depend on it.
