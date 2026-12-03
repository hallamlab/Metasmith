# PROGRESS (updated 22:40 MST, 2026-11-28)
Done:
- metasmith 0.26.2 in envs/msm_env; GUI `msm gui --port 8092` PID 1549267 (log logs/gui.log, workspace metasmith_ws).
- Agent victorious-fir on fir:/scratch/user/msm_e2e/run-4-fir (SLURM def-account_cpu / def-account_gpu, gpuType h100).
- engcyc_prep_references (workflow outstanding-dragonfly, run onhoh, task ekrKC9dy): COMPLETED. refs ~802G on fir.
- engcyc_metagenomics (workflow handsome-taipan, SRR9658108 short case, default targets), run kApcR1nw, nxf driver PID 36553 on fir: ALIVE.
- Partial collect of kApcR1nw to ./results started 22:35 (CLI: `msm workflow collect agents/victorious-fir.yml kApcR1nw --dest <sandbox>/results`, bg task bx6nnyzo6 / output in <agent tmp>).
Stuck:
- fir Slurm job 6974262 nf-p177__gtdbtk_de_novo (node fc30460) RUNNING since 13:28 but its .command.log last written 13:30 (sequence 189725/189808, then silent 9h). CPU use fell to ~1 core ~19:30. Not cancelled: cancelling discards ~9h compute, needs user OK. Slurm limit ends 2026-11-30 13:28.
Ignored failures (nxf "Error is ignored"): p74 ganon2 OOM(247); p149 amrfinderplus; p152 deeparg; p191 interproscan_pfam shard mismatch; p88 clean (exit 140, retried, succeeded).
Side effects: duplicate workflow tactful-sawfly (run gOccA launch refused by PID.lock, its staging rewrote kApcR1nw workflow.params.yml/gpu.json; live nxf unaffected).
Next: finish collect; when gtdbtk resolves (or user decides to cancel), rerun collect and update REPORT.md/CONTROL.json.
