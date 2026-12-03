# run-4 (release candidate 0.26.0+ea75c3f, 2026-11-24)

Goal: install the release candidate from a local conda channel and SIF, start `msm gui`, and drive it in a headless browser. Two stations ran at once, one Haiku agent each, both on sample SRR9658108. Station A on sockeye ran `engcyc_prep_references_lite`, then `engcyc_metagenomics_lite`. Station B on fir ran `engcyc_prep_references`, then `engcyc_metagenomics`, unsplit. Both started at 17:19.

- fir gave up at 17:31 (`fir/REPORT.md`, `CONTROL.json` give_up).
- sockeye was stopped by the operator at 17:40 (`sockeye/STOP.json`). Its setup could not run, so its compute jobs could not pull images, and its downloads had reached 35.6 GB.

Kept beside this file, per station: the agent's `STEPS.md` and `PROGRESS.md`, the watcher's `watch.csv`, and fir's `REPORT.md` and sockeye's stop record.

## What happened

1. Both installed the candidate, started `msm gui` and deployed. On fir the first deploy failed: the image tag `0.26.0-ea75c3f` is unpublished, and the staged SIF was not where the deploy looked. The agent changed the tag to `0.26.0` and deployed the old release image.
2. Both prep templates solved, then flagged five empty inputs: `ref::mnxr_lookup`, `ref::label_transfer_landmarks`, `ref::lane_calibration`, `modelling::media` and `modelling::medium_name`. The GUI refuses to run a plan with an empty row. fir stopped here.
3. sockeye deleted the five rows (no prep step reads them) and pressed set up. Setup died at staging with "spec not found for the module 'buildAspireLiteratureContaminants'" (steps 14 to 16).
4. sockeye ran the prep as a real run instead. Its downloads ran on the login node. Its first compute job could not pull its image, because sockeye compute nodes have no route to quay.io and only setup pulls images (step 18).

## Issues, ranked by how far each blocks a new user

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | error | setup run | Setup never worked on a staged workflow. The staged bundle prunes its transform libraries to the plan's steps, but keeps the full index. Setup walked the whole index to find `pullContainer`, loaded a pruned file, and died. `pullContainer` itself was never staged. | 2d3c6af5: staging always keeps `pullContainer`; setup finds it by key |
| 2 | error | engcyc templates | Both main templates plan the GPR, ProteinBERT and CarveMe lanes, which read five inputs no step makes. Three are fabfos bake products with no download, and the other two are a growth medium. A new user cannot run either template. The prep templates copied the five empty rows although no prep step reads them. | feat/engine/gpr-refs: port the `mnxr_lookup` and `label_transfer_landmarks` builds from fabfos and ship `lane_calibration` as a resource. feat/engine/complete-medium: CarveMe gapfills on a supplied complete medium by default |
| 3 | error | e2e harness | The harness staged the candidate SIF in `<home>/container_images`. fir's login shell sets `APPTAINER_CACHEDIR`, which the engine's image store follows, so the deploy pulled from quay and failed. | 2d3c6af5: stage under the remote `${APPTAINER_CACHEDIR:-<home>/container_images}` |
| 4 | guess | docs | No docs page launches the web GUI. Both agents found `msm gui --port` from `--help`. | T16 docs page (run 3 issue 5) |
| 5 | ambiguity | GUI recipe rows | Removing a row takes two clicks ("click again to confirm"). The sockeye agent's first pass only armed the crosses. | none: the confirm is deliberate (run 3 issue 1) |

## Not tested yet

Setup as steps, the size warning against the measured footprint, the second-setup re-link, split SRA accessions through the GUI, and every workflow step. All wait on the next round.

# Round 2 (release candidate 0.26.0+07c4db2, 2026-11-26)

Both stations ran the prep templates through the GUI from 13:30. Setup ran as steps on both. The operator stopped fir at 16:55 to relaunch on a newer candidate. The watcher stopped sockeye at 16:06 on a false cap crossing (row 4). Records are in `round2/`.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | error | downloadGtdbRrna (sockeye) | The step bound its output by `.local`, which is the agent container's `/ws/...` path. The tool container starts from the host, so the mount source did not exist. It failed three times. | 6cd7ec31: bind `.external`. ezpred had the same bind |
| 2 | error | downloadVirsorter2DB (sockeye) | `virsorter setup` failed to create its `vs2` conda env after about 4 min, with 2.2 GB of packages fetched. snakemake hides conda's message. The same image passed on fir. | open: watch round 3 |
| 3 | error | downloadDbcanDB, buildMeropsDB (fir) | The dbCAN host returned 503, because dbCAN moved to S3. MEROPS `pepunit.lib` has CRLF line ends and a stray space, which DIAMOND refuses. | a44d3707, 127c2c04 |
| 4 | harness | watcher | The watcher summed bytes per filename. A product is hardlinked from its work dir, the cache and the run's results, so it counted each one up to three times: 563 GB on sockeye where `du` gave 187 GB. It killed sockeye on that. The setup estimate (~162 GB) was close to the truth. | watcher counts each inode once |
| 5 | ambiguity | GUI set up button | Both agents clicked "set up" 3 times with no effect before the size confirm appeared. The confirm reverts after a few seconds. fir launched only on a double click. | open |
| 6 | guess | CLI | `metasmith workflow wait <agent> <key>` wants the agent YAML path, not the agent name. The docs are silent. | open |

# Round 3 (release candidate 0.26.0+28876c1, 2026-11-26)

Both stations relaunched with `--warm` at 18:05. fir kept running. The operator stopped sockeye at 21:45 and relaunched it on 0.26.2+630bf27. Records are in `round3/`.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | error | cache, every station | `--warm` gave 0 hits in 53 steps. A leaf's id was its absolute path and mtime on the client. The GUI clones the standard library afresh per install, so every env file got a new id and every key changed. A user who reinstalls re-downloads every reference. | ce14980e: a file of 1 MiB or less is keyed by its library path and bytes. Directory leaves are still stat-keyed |
| 2 | error | downloadVirsorter2DB (sockeye) | The vs2 conda env took ~100 min on sockeye's Lustre. The protocol reported success at 1 h 50 min, and wrap-up crossed the 2 h limit. Nextflow's local executor killed it and reported `IllegalThreadStateException: process hasn't exited`, not a time limit. Round 2's failure was likely the same. | a57295e8: 8 h |
| 3 | harness | watcher caps under `--warm` | A warm round starts with the earlier rounds' cache on disk, which counts against the cap. fir started at 888 GB against 1.5 TB. | open: replace the watcher by hand (fir 4 TB, sockeye 900 GB) |
| 4 | ambiguity | GUI set up button | Again, the size confirm reverted before the agent clicked it (sockeye). | open, round 2 row 5 |
| 5 | error | downloadAntiSmashDB (fir) | The download and data prep passed in 10 min. The `antismash --check-prereqs` that followed tests every module's tools. CASSIS needs meme and fimo, which antismash/standalone:7.1.0 omits, so the step failed twice. No lane enables CASSIS. | drop the check. `download-antismash-databases` already runs `prepare_module_data` |
| 6 | watch | setup, failed download | Nextflow ignored the failed step and setup carried on. Check that the GUI reports the missing reference at the end of setup, and what the main workflow does without it. | open |
| 7 | slow | downloadGanon2DB (fir) | genome_updater fetches 105k RefSeq assemblies with `-t 4` on the login node: 57% after 4.4 h, so ~7.5 h in all, the last setup step. Each file logs a progress line plus a perl locale warning, 60 MB of logs. | open, after run 4 (an edit re-keys the step): raise `-t`, export `LC_ALL=C` |
| 8 | slow | downloadVirsorter2DB (sockeye, round 4) | `virsorter setup` built its conda env for 2 h 50 min on Lustre before the database fetch began. The 8 h limit holds it. | open, after run 4: an image with the env baked in |

# Round 4 (sockeye, release candidate 0.26.2+630bf27, 2026-11-27)

Launched 22:20. Setup (engcyc_prep_references_lite) completed at 03:20: ~162 GB, 10 images, VirSorter2 inside its 8 h limit. The agent stopped at the metagenomics solve. Rows 5-8 above were filed during this round.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | error | GUI, sheet mode | Pasting a sample sheet (`sample,forward,reverse`) turned every field on every row into a column picker. The template's constants (medium table and name, contig_study, eggnog_source, read_metadata) registered nothing. The solve found no plan, so the run never started. | ea58a129, 60dc45aa: under a sheet a typed row stays typed. With no bound row above it, it is one shared item. Below a bound row, it gives one item per sample |
| 2 | ambiguity | GUI, SRA accession | The sample paste box reads paths and URLs. The agent found no way to give SRR9658108 as an accession, so it used the ENA FASTQ URLs. | d56bae05: engcyc doc gives the recipe (read_pair row as the accession type, read rows deleted). Solves in 82 steps, typed or from a sheet |
| 3 | workaround | engcyc case choice | The agent read the vendored spec.yml to learn which cases to delete. The GUI text says to delete cases without samples, but not which case is which. | d56bae05: engcyc doc names the cases and which to keep |
| 4 | ambiguity | docs/setup/deployment.rst | It says the run must use the agent and task of the setup run. The metagenomics workflow is a second workflow, so the agent could not tell whether the references would come from the cache. | d56bae05 |
| 5 | error, unreproduced | `mamba run -n msm_env msm gui` | Exited with `PackageNotFoundError: werkzeug`, which is installed. The relaunch overwrote the log. The docs say to activate the env, which worked. | open |
| 6 | harness | watcher | fir read exactly 139,939 files / 1.43 TB twice (00:25, 02:32), and sockeye 159 GB once, between ~1.8 TB and ~460 GB readings. A probe likely stopped partway. A low reading can hide a cap breach. | open |

Round 3 on fir was stopped by the operator at 04:20 on 2026-11-27, inside ganon2's 8 h download. Its build predates leaf identity, so none of its cache could hit a later build. Its home was deleted, and fir relaunched fresh. Records are in `round3/fir/`, and round 4's sockeye records are in `round4/sockeye/`.

# Round 5 (release candidate 0.26.2+d967a2d, 2026-11-27)

The build carries the sheet-literal fix, the antiSMASH fix and the docs above. sockeye relaunched warm at 04:25 (watcher 900 GB). fir relaunched fresh after its home was deleted (watcher 3000 GB).

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | ambiguity | GUI set up button | Both stations again: the "fetch ~N GB?" confirm reverted on its 4 s timer before the agent's second click. | committed after this build: set up and reset stay armed until the pointer or focus leaves, as the delete control does (bd23b804) |
| 2 | ok | sockeye setup, warm | The setup run completed in 18 min (04:30 to 04:48) with 0 errors, nearly all from the round 4 cache. The new leaf ids hold across a reinstall. | - |
| 3 | ok | fir, SRA via the GUI | The agent followed the engcyc doc's recipe: read_pair row as `ncbi::sra_short_read_accession` = SRR9658108, read rows deleted. It solved after it deleted the empty rows of the deleted cases. | - |
| 4 | error | GUI stage and run (sockeye, engcyc_metagenomics_lite) | The run job failed in the GUI thread: `GpuRequirementError: workflow requires a GPU but none was declared for this run; offending transforms: clean (step 44)`. Only `RunWorkflow(gpus=Gpu(...))` declares a GPU. The GUI and `ops.runtime.run` cannot, so no GUI user can run an engcyc template. The agent took the click as a launch and polled for a log that never came. | 550fe2c6: GPU memory field on the run panel when a step requires a GPU; launch refused at once without it; `--gpu-memory` on the CLI. The harness tells the agent each cluster's GPU account |
| 5 | harness | watcher on sockeye | Every walk of the warm home hit the 15 min timeout. The readings were lower bounds (631 GB). | 30 min walk, sockeye watcher restarted 05:29. The 05:46 walk was complete: 120k files, 632 GB |

# Round 6 (release candidate 0.26.2+e0f658e, 2026-11-27)

Both stations relaunched warm at 06:28, sockeye under a 900 GB cap and fir under 3000 GB. The build adds the GPU field (550fe2c6), the set-up confirm that stays armed, and the GPU accounts in the prompt. Records from round 5 are in `round5/`. Round 5 on fir was 2 h into setup (776 GB). Its finished steps should hit the cache and its partial downloads resume.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | ok | GUI GPU field (sockeye) | The agent launched engcyc_metagenomics_lite with the prefilled 16 GB GPU field. | - |
| 2 | error | Nextflow compile (sockeye, 82-step plan) | `Script compilation failed: MethodTooLargeException: Main$_runScript_closure166$_closure660.doCall`. The generated `workflow {}` body is 662 lines in one closure, over the JVM's 64 KB method limit. The 55-step prep plan fit. The full 178-step plan cannot. | worker feat/engine/nf-method-size: split the workflow body in the codegen |
| 3 | ambiguity | unread-param warning | Setup warned that `slurmGpuAccount` is "read by no transform". The engine's GPU config reads it. | slurmGpuAccount added to ENGINE_PARAM_KEYS |
| 4 | guide | GUI case removal (both stations, rounds 5-6) | Deleting the hybrid and long cases left their empty read rows, and the solve reported an unfinished recipe. | removing a case now removes the rows only it read |
| 5 | workaround | GUI row edits | Rows reorder after each edit, so the agent hit the wrong row (the hybrid case's read_pair) several times and rebuilt the workflow. | open |
| 6 | ambiguity | docs, engcyc lite | The doc named only the full templates. | the doc names the lite templates |
| 7 | workaround | `run completed at` sentinel | The agent found no sentinel line in agent.log after a setup that was all cache hits. It used the GUI status instead. | open: check which log it lands in on an all-cached run |

# Round 7 (release candidate 0.26.2+a7bdba0, 2026-11-27)

Both stations relaunched warm at 08:20, sockeye under a 900 GB cap and fir under 3000 GB. The build adds the split workflow body (1278169d), case removal that removes its rows, and the lite templates in the docs. Round 6 records are in `round6/`. fir was at ~900 GB of setup.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | error | setup, both stations | Setup aborted with `NullPointerException: Cannot load from object array because "this.keys" is null` at `LazyMap.buildIfNeeded` <- `Orchestrator._closed`. Since 1278169d the footprint readers map comes from JsonSlurper, whose LazyMap two Nextflow threads raced to build. Stub fixtures were too small to hit it. | Orchestrator.footprint keeps plain copies. Stations stopped 08:52 |

# Round 8 (release candidate 0.26.2+85a93a4, 2026-11-27)

Both stations relaunched warm at ~09:15 with the LazyMap fix. Round 7 records are in `round7/`.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | ok | sockeye, engcyc_metagenomics_lite | The 82-step run compiled and executes: getSraShortReads, kraken2, metaphlan and others submitted. | - |
| 2 | error | sockeye compute nodes, images | p27 seqkit_reads and p29 sylph failed: `staphb/seqkit:2.13.0` and `staphb/bbtools:39.49` were not in the store, and the compute node has no route to registry-1.docker.io. The agent ran set up only on the prep workflow, which pulls only the prep plan's images. The run's image check is a log warning by design, since lazy pulls are right where nodes reach a registry. | Doc line reverted (Tony: fix in code, docs only for usage). Prep templates pull every image their workflow uses on the login node, and a run pulls any image still missing: feat/engine/run-pulls-images, WIP b8268c29 |
| 3 | error | sockeye, run Hy0Tb5M9 | p31 kraken2 also failed on `staphb/bbtools:39.49`. The run ended with 21 of 24 tasks done. Every step downstream of read cleaning (BBDuk -> assembly -> binning -> annotation) waited on the failed bbtools steps and never ran. The agent collected 23 partial results (775 MB) through the GUI. | Same fix as #2. Blocks round 9 |
| 4 | note | fir, prep setup | At 10:24 fir was still in prep setup (righteous-octopus, ~1014 GB on disk, no new STEPS entry since 09:58). | Watch |

# Round 9 (release candidate 0.26.2+5f7fae4, 2026-11-27)

Both stations relaunched warm at ~12:05 with the image fix: prep templates pull every image their workflow uses, and a run pulls the images missing from the store (2f271f64). Round 8 records are in `round8/`. The lane changes merged after this build (lane-gap) wait for the next round. At ~13:20 sockeye was in contention and Tony moved lite to fir, the cluster with the most CPU: the sockeye run stopped mid-setup (records in `round9/sockeye`), and lite relaunched on fir as station `fir-lite` beside full.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | friction | fir, GUI inputs | The agent's first scripted click on a template row's delete cross only armed it (red check), and it took a second, real click to delete the row. This is the two-click confirm from bd23b804 working as designed. | none: the confirm is intended, and the armed cross's title names the second click |
| 2 | ok | fir-lite, setup | One image pull (metadecoder) crashed with `pthread_create failed: Resource temporarily unavailable`: fir login1's per-user thread limit, with two stations' pulls and downloads on the node. The pull's one retry succeeded 19 min later. | none: the retry-once-then-finish policy for pulls absorbed it |
| 3 | watch | fir, GUI log | The GUI logs `probe failed for run [lime-waxbill/...]: run 1 out of range (1..0)` for a workflow with no runs yet. Harmless so far. | to read if it recurs |

# Round 10 (release candidate 0.26.2+5e44114, 2026-11-27)

This build adds the lane work (BUSCO marker lane, the DRAM-v port, DeepTFactor, PredicTF, TCDB, PromoTech, InterProScan as five member lanes, PSORTm on LCA* taxonomy) and the witness gate on merged multi-case plans. fir-lite relaunched warm at ~17:55 from round 9's cached lite setup; its round 9 records are in `round9/fir-lite` (setup clean; the lite run reached 24 steps with no failure before it was stopped). fir full stays on round 9 until its Ganon2 build finishes, then relaunches.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | waste | fir full setup, downloadGanon2DB (and 18 other download transforms) | The protocol's `mv` from the staging dir (home bind) to the output (`/ws` bind) crosses two container mounts of one Lustre filesystem, so it falls back to copying: 61,751 genomes copied for 30+ min after a 6 h download, and every staged download pays one full copy and transiently double disk. | Proposed: `ExecutionContext.Move` renames on the host through `external_shell`, and the 19 staging transforms call it. Editing them retires their cached references (protocol-file hash), so a warm rerun re-downloads. Held for Tony's call; then on feat/engine/host-move, merged before the release (no download re-test). |
| 2 | bug | fir-lite run OGOoRAke, seqkit_reads | `seqkit convert --dry-run` exits 255 "quality encoding not consistent" on SRR9658108 as fastq-dump interleaves it: read 29 (`@15/2`) scores entirely in B..G, seqkit classes that one read Illumina-1.5+ only and the intersection with Sanger empties. The bbduk chain (and everything after) cannot start. | 28964c2a: detect the offset from the quality scores (any character under '@' means Phred+33; scan up to 100k reads); long reads are always Phred+33. Round 11. |

# Round 11 (release candidate 0.26.2+7705df9, 2026-11-27)

This build adds the seqkit encoding fix (round 10 row 2). fir-lite relaunched warm at ~20:50; its round 10 records are in `round10/fir-lite` (lite setup clean, 27 steps; the lite run stopped at seqkit_reads). fir full stays on round 9 until its Ganon2 copy finishes, then relaunches on this build.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | harness | watch_remote STOP | Stopping run-4-fir matched run-4-fir-lite as a prefix (squeue workdir and process cwd/argv), killing lite's live round 11 run at megahit and 11 Slurm jobs. | 1d4f1c78: match the run dir exactly (dir, or dir followed by /). Dry-run on fir confirmed. Both stations relaunched on round 11 ~21:35; fir full's round 9 records in `round9/fir`, lite's partial round 11 in `round11/fir-lite`. |
| 2 | bug | fir full setup (both attempts) | Nextflow aborts at startup: "unable to create native thread" (pthread_create EAGAIN on Actor Threads). The driver JVM allows up to 512 virtual-thread carriers, and a fir login node allows each user 512 pids, threads included. Round 9's full setup survived only because it ran alone on login1. | f228cef4: carrier ceiling 128. Build 12. |
| 3 | agent | fir-lite | The agent typed its remote workspace as `run-4-fir-lit`, so the run went cold (re-downloading 168 GB beside a warm cache) and doubled the login-node load. Agent error; no product fix. | Stopped; dir removed except one busy subdir (`run-4-fir-lit/runs/aLahFOvo/_metasmith/task/data/TajtgtPdwTNM`, a stale mount on another node). |
| 4 | harness | watch_remote STOP | Drivers inside the agent container have cwd `/msm_home/runs/<key>`; once their parent is killed they reparent to init and escape both matches. Round 9 full's nextflow lived on 10 h after its stop (cwd deleted); the mistyped lite run's survived too. Both killed by PID. | Round 11's full driver escaped again into round 12 (killed by PID). Fixed: STOP also matches a process whose `/msm_home` bind (mountinfo root) is the run dir, and `kill -9`s survivors after 5 s. Dry-run on fir: the two stations' sets are disjoint (52 vs 88 pids). |
| 5 | gui? | fir full agent | Agent reports the run params (slurmAccount, slurmGpuAccount) were cleared after a page reload and had to be re-entered. | Confirmed in WorkflowView.svelte: `runParams` is page state, re-seeded from the agent's defaults on load, so values typed for this run are lost on reload (per-step resource overrides are already kept per workflow). ffec2d2e: typed run params ride the workflow's request.yml and come back on load (GUI backend 280 passed; bundle compiles). In the next build. |
| 6 | gui | fir-lite agent | The solve button was not discoverable by looking at the page; the agent found it by DOM text search. | The button is a primary `solve` directly under the recipe card; engcyc's long recipe pushes it below the fold for a screenshot-driven agent. No change. |

# Round 12 (release candidate 0.26.2+752a2b8, 2026-11-27)

This build adds the driver thread cap (round 11 row 2). fir full relaunched warm ~22:45, fir-lite ~22:50. Lite setup completed clean at 22:55 and its run started at 23:00.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | waste | fir full setup, downloadMetabuliDB | The Metabuli download (192 GB) misses the cache on every install: task_cache/staging/downloadMetabuliDB holds four keys and 357 GB of partial downloads. It requires `lib::metabuli_gtdb`, a directory, and a directory's instance id is its absolute path and mtime, so each install's fresh library clone mints a new id and a new key. Same for every `lib::` resource directory (psortm_prep, ...). A version upgrade would re-download it too. | 3ef00d5e: a directory whose regular files total 1 MiB or less (1024 entries, `__pycache__` skipped, no symlinks) is named by its relative paths and bytes; larger stays path+mtime. Template golden regenerated, tests/metasmith/cache 255 passed. Asked Tony 23:15; done without an answer because of row 5. |
| 2 | flake | fir-lite run, metadecoder (job 6785533, node fc30560) | `joblib/parallel.py` read truncated at line 2073 (SyntaxError). The file in the verified sandbox is whole (2,101 lines) and imports cleanly from the login node. A transient Lustre client read on that node. | none; a rerun passes. |
| 3 | bug | fir-lite run, vfdb_lane | `annotation_table.py` read DIAMOND outfmt 6 as strict UTF-8; VFDB titles (`stitle`) carry Latin-1 byte 0xa0. | 55c5fe8a: decode with `encoding_errors="replace"`; covers the four protein-resistome lanes. |
| 4 | bug | fir-lite run, clean (GPU) | sbatch refused: fir now requires a GPU model, and metasmith asked a bare `--gpus-per-node=1` with no way to name one from the GUI or CLI. | e15426b1: the request reads the run's `gpuType` param (Nextflow-checked: `--gpus-per-node=h100:1`); deployment.rst says how to set it. |
| 5 | waste | fir-lite analysis run | The run re-downloaded UniRef50, GTDB, Kofam and InterProScan that its own setup run had just cached: the analysis run is a separate deployment, so every `lib::` directory had a new path and every build that reads one missed. | Attributed to row 1 at the time. Round 13 row 1 shows a second cause that also re-downloads exactly these: a failed cache probe. Round 12's run dir is gone, so which one hit here is unverified; both are fixed. |

# Round 13 (release candidate 0.26.2+72ac7d9, 2026-11-28)

This build adds small-directory content identity, lenient DIAMOND titles, `gpuType`, run params kept across reloads, and the driver thread cap. fir full relaunched warm ~01:10, fir-lite five minutes later. Round 12's records are in `round12/<station>`. Expect one more miss for every step that reads a `lib::` directory (their keys move once), Metabuli's download included.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | bug | fir-lite analysis run ufzXt67u | The cache probe (footprint pass) died with "unable to create native thread": it decides every step at once, and each decision started a python key helper plus two reader threads, hundreds against fir's 512-pid limit. The OutOfMemoryError escaped the helper's `catch (Exception)`, the probe failed, and the run remade every deleted product: UniRef50, GTDB and Kofam re-downloaded although setup (keys identical, verified per step) had cached their builds. | abc967d9: at most 8 helpers at once (a j.u.c Semaphore), and the probe runs on virtual threads with the 128-carrier cap. test_footprint 7 passed. Build 14. |

# Round 14 (release candidate 0.26.2+fd14c9a, 2026-11-28)

This build adds the cache-probe helper cap (round 13 row 1). Both stations relaunched warm ~02:00, lite five minutes after full. Round 13's records are in `round13/<station>`: lite setup clean (28 steps), its analysis run stuck re-downloading; full setup at 43 steps, in the Metabuli and Ganon2 downloads (same keys as round 13, so their partials resume).

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | bug | fir-lite run, merge_candidate_calls | UnboundLocalError: a later `sample = ...` inside `protocol` made `sample` local, so `context.SourceOf(call_table, sample)` read it unbound. | 43927416: the local is `label`. Pyflakes over every transform and resource script finds no other referenced-before-assignment. |
| 2 | data | fir-lite run, das_tool | DAS_Tool exits 1: "No bins with bin-score >0.5". Reproduced by hand (`/scratch/user/msm_e2e/dastool_probe`): best bin 0.098. SRR9658108 is 3.5 M pairs and assembles into 41,202 contigs; only 222 carry a single-copy gene and 13 of those are binned, so no bin passes 10% completeness. The tool is right; the run loses its whole MAG branch. | open, Tony: an empty consolidated bin set as a success, a lower `--score_threshold`, or a deeper test sample. |
| 3 | ok | fir-lite run | The cache probe now works (64 deleted members skipped); the agent set `gpuType=h100` from the docs; 172 steps completed by 02:41. | — |
| 4 | bug | fir-lite GUI log | "run param [gpuType] is read by no transform": the Slurm GPU request reads it (`gpu._gpu_request`), the unread-param check did not know. | gpuType is an engine param key. |
| 5 | tooling | fir-lite GUI | The agent's browser tool: the solve page snapshot passes its token limit; typing into a filled type field appends (the caret goes to the end by design, TypeSelect.svelte); ref clicks on discard buttons hit trail markers. Each recovered by another selector. | none: browser-tool quirks, not user traps. |
| 6 | ok | fir-lite run | Agent gave up at 03:44 as partial: 208 completed, the two failures above, promotech and CLEAN still on Slurm (~3 h each). | — |
| 7 | bug | fir setup, every Slurm step | buildGanon2DB was OOM-killed (137) in `raptor build` after 3 h, and Nextflow ignored it instead of retrying with doubled memory: the agent bootstrap exits with its cleanup's status, so `.exitcode` read 1. The agent blamed `params.process.tries` (it is read correctly) and reran setup with `process_tries=3`. | The bootstrap exits with the step's own code (`STEP_EXIT`), pinned in test_env_deploy_scripts.py. |
| 8 | bug | fir setup, buildGanon2DB | 64 GB is too small for the raptor index of RefSeq archaea+bacteria top-1 (~105k species); MaxRSS hit the cap. | 256 GB, as buildMetabuliDB. |
| 9 | ok | fir setup | downloadMetabuliDB then buildMetabuliDB (64 CPUs, 256 GB) completed: first real run of the Metabuli chain. | — |

# Round 15 (release candidate 0.26.2+9ba5a94, 2026-11-28)

This build adds merge_candidate_calls (row 14.1), the step exit code through the bootstrap (14.7), buildGanon2DB at 256 GB (14.8) and gpuType as an engine param (14.4). das_tool (14.2) is unchanged pending Tony. Before relaunch, the failed Ganon2 build's work dir (245K files) was deleted to bring fir /scratch from 959K to 714K of its 1,000K file quota. Both stations relaunched warm ~06:30, lite five minutes after full. Round 14's records are in `round14/<station>`.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | ok | fir-lite run | merge_candidate_calls completes (14.1). Most steps hit the cache; the run failed at 06:53 after 71 steps. | — |
| 2 | data | fir-lite run, das_tool | Same as 14.2. | open, Tony. |
| 3 | node | fir-lite run, CLEAN | CUDA out of memory in ESM-1b's `model.cuda()` (about 2.6 GB) on a whole H100 (fc10512, job 6934041). Round 14's CLEAN ran 3 h on fc10610 without it. The agent read `msm_gpu 81559` as memory in use; it is the engine's `memory.total` probe. Exit 1, so no retry. | none yet: watch for a repeat. |
| 4 | bug | fir GUI | A second unread-param check, the GUI's launch warning, also flagged gpuType. | It reads `ENGINE_PARAM_KEYS` too; both checks pinned in test_unread_params.py. |
| 5 | ok | fir setup | buildGanon2DB completed at 256 GB in 4 h 12 min (peak RSS at the cap, page cache included; `raptor build` slowed but finished). Setup done 11:51, 43 steps. The full analysis (199 steps) started through the GUI. | — |
| 6 | decision | das_tool (14.2) | Tony: separate tool failures from data outcomes. A step that succeeds with zero bins is a result, and the run goes on. | DAS_Tool's no-bin exit is a success with an empty table and summary, and a warning names the best candidate's score and `allBins.eval`. Engine: `TransformInstance(may_be_empty=[...])` makes only those products optional Nextflow outputs (test_forks.py). |
| 7 | bug, latent | solver | The 7 fork tests in test_forks.py fail at HEAD: `msm_solver check` refuses every plan with a fork ("derived step=1 slot=N"). No shipped transform has a second product group, so no template is affected. | open, diagnosed: not a solver change. The fork planner's downstream steps name, as parent, a copy of the fork product that no step in the merged plan produces (an orphan endpoint). The witness gate on merged plans (7d0bdeb1, 2026-11-27) refuses it correctly; before that gate the plan ran unchecked. Fix belongs in case_merge's fork splice (1ae54c74, 8cf7cddb). |
| 8 | bug | fir run, amrfinderplus_lane and deeparg_lane | argNorm writes `# argNorm version: 1.1.0` above the tool's header, and annotation_table.py read that line as the header. | Both parsers skip the argNorm preamble. Checked on a DeepARG file of argNorm's shape. |
| 9 | resources | fir run, ganon2 | ganon-classify was killed (signal 9, exit 247, so no retry) loading the index: ganon2.hibf is 258 GB and the step asks 32 GB. | Tony: ganon2 asks what Centrifuger asks, 288 GB (short- and long-read). Kraken2 drops from 128 to 64 GB: it peaked at 32 GB. MetaPhlAn (64 GB) and StrainPhlAn (48 GB) peaked at their caps with real output (6.9 M reads profiled; markers written), the database in page cache. |
| 10 | GUI | fir GUI | The agent typed 16 into the GPU memory field because stage-and-run stayed disabled until it had a value; the lite agent typed 80 for the same card. | open: the field's default or its guidance. |
| 11 | bug | fir run, interproscan_pfam_lane (second ORF set) | The batch splitter names records `<stem>~<id>`; InterProScan drops the `~` from ids, so all 553 Pfam rows matched no ORF. The first ORF set has plain ids and passed. | interproscan_gff.py `--rename` gives InterProScan neutral ids (`q1`, ...) and `--ids` maps its GFF3 back; all five InterProScan transforms use it. |
| 12 | GUI trap | fir-lite GUI, recipe rows | On a case tab the recipe lists every case's rows, and each row's case toggle read "in short" whether or not it was pressed. The agent edited the hybrid case's `read_pair` (value `hybrid_1`) as the short case's, deleted its zipped rows, then removed the hybrid case and the SRA row with it. The short case kept `short_1` and two empty zipped rows ("[sequences::zipped_*] has no path"), and the agent repeated it in a second workflow. | The toggle reads "in short" only when the row is in the case, and "add to short" otherwise. |
| 13 | decision | lite, GPU | Tony: lite has no GPU step and serves as the demo test. Full keeps both LCA* and full Metabuli. | CLEAN leaves lite. The GPR table takes a variadic set of `annotation::metabolic_lane_table` members (KOfam, CLEAN, UniRef50, ProteinBERT, DeepEC, eggNOG extend it); `gpr_table.py --lanes` resolves them to a `LANE_SETS` entry. Full names chosen_4; lite names the new lite_4 (DeepEC in CLEAN's place). Lite: 121 steps, no GPU. |
| 14 | ok | fir run, end | kApcR1nw completed on its own at 05:49 on 11-29: 512 steps, the 4 known ignored failures. The agent had given up at 22:50, reading the GTDB-Tk de novo job (no log output for 9 h) as stalled. Records in `round15/fir`. | — |
| 15 | design | fir run, gtdbtk_de_novo | To add our MAGs to iPHoP's host database, the template ran GTDB-Tk `de_novo_wf` with every GTDB reference: one FastTree over 189,808 sequences, 15 h 57 min, 170 GB RSS, scratch in the container's `/tmp`. Tony: iPHoP runs on our MAGs only. | 4cf9d7dd: `iphop_add_to_db` runs `de_novo_wf --skip_gtdb_refs` on our MAGs, with the classify_wf calls as its taxonomy and `--tmpdir` in the work dir. The two de novo transforms and the graft lib are deleted. A domain with under 3 MAGs in 2 lineages falls back to iPHoP's base tree. |
| 16 | bug | fir GUI, duplicate workflow | The agent launched a duplicate workflow beside the live run. PID.lock refused the launch, but its staging had already rewritten the live run's `workflow.params.yml` and `workflow.gpu.json`. Nextflow had loaded its config, so the run was unaffected. | 5098b028: the duplicate had the same plan, so the same task key and run dir. StageWorkflow and RunWorkflow check the run's PID.lock before writing anything. |
| 17 | GUI | fir GUI, case removal | "remove case" removed the short case instead of the hybrid one. | Not a bug: the button removes the selected tab, and the agent's click on the hybrid tab missed. The button now names its case ("remove hybrid"). |
| 18 | docs | `workflow collect AGENT TASK` | The CLI refused the agent name (FileNotFoundError) and took only the agent YAML path. | 1e60d532: every agent command resolves a bare name to `agents/<name>.yml` in the project. |
| 19 | harness | watch_remote stop | The `--max-files 1` stop walked the whole fir run dir before acting and timed out after 10 min without cancelling anything. | ea66c839: `--stop` cancels and kills without a walk. The watcher walks every 15 min (3e3cbd0a). |

# Round 16 (release candidate 0.26.2+ab3cff5, 2026-11-28)

Lite only: build 18 adds rows 15.6, 15.8, 15.9, 15.11, 15.12 and the lite lane set (15.13). Full kept running round 15. Round 16's lite records are in `round16/fir-lite` (an attempt the GUI blocked, fixed in b15ba3c6) and `round16/fir-lite-rerun` (the clean run below).

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | ok | fir-lite | Setup 25/25, then engcyc_metagenomics_lite on SRR9658108: 211 steps, 0 failed, through the GUI. | — |
| 2 | not reproduced | fir-lite install | `mamba run -n msm_env msm gui` died after compiling the libraries with "No package metadata was found for werkzeug"; the agent ran `envs/msm_env/bin/msm` instead. The same command, env and HOME serve on rerun, and `importlib.metadata.version("werkzeug")` resolves under `mamba run`. | none: watch for a repeat. |
| 3 | tooling | fir-lite GUI | The agent read the setup-commands box as one line: the browser tool's snapshot shows a textbox value with its newlines collapsed. The box held both lines. | none. |
| 4 | docs | engcyc page | The SRA edit did not say which case holds the `read_pair` row, so the agent first edited the hybrid case's. | The page names the short case, and the long case for a long-read run. |
| 5 | GUI gap | fir, GPU list | With the GPU field gone (034db8d0), a GUI user had no way to list a site's GPUs: params took JSON scalars only, and the preset is not editable from the GUI. A full run (CLEAN needs a GPU) would be refused. | Agent and run params read any JSON value, so a `gpus` row takes a JSON list. The launch refusal, the plan note and deployment.rst name the row. |
| 6 | ok, resources | fir run, CLEAN | Round 15's CLEAN hit its 4 h wall (exit 140); the retry at 8 h finished in 21 min. | none: the retry did its job. |

# Round 17 (release candidates 0.26.4+2eaf4e8 and 0.26.4+b2b6cd8, 2026-11-29)

Lite moved to nibi on build 21. Its setup started warm from fir-lite's 25 reference entries, copied by Globus (231 GB, no analysis outputs). Full on fir runs build 22, which makes iPHoP use our MAGs only (row 15.15). Records are in `round17/<station>`.

| # | class | where | issue | fix |
|---|---|---|---|---|
| 1 | ok | nibi lite | Clean. engcyc_prep_references_lite 84/84 from cache, then engcyc_metagenomics_lite on SRR9658108: 296 tasks, 0 failed, through the GUI. | — |
| 2 | GUI | nibi GUI, agent params | After deploy, the default-params panel re-rendered with only `slurmAccount`, and the agent re-added `slurmGpuAccount`. A double-click on "+ a param" made two blank rows. | Lost on disk, not only hidden: `ops.agent.deploy` loaded the agent at the start and saved that copy at the end, over the autosave that landed during the deploy. It now writes only `real_path` onto the agent as it is on disk. "+ a param" focuses an existing blank row instead of adding a second, and the problem lines sit below the button so a blur that clears one no longer moves the button under the click. |
| 3 | GUI | nibi GUI, type comboboxes | Typing appends to the current value, so the agent selected all and deleted before typing. | The first keystroke after focusing a settled type box, or after a pick, replaces the type. Moving the caret first keeps it for editing. |
| 4 | docs | deployment.rst | `slurmGpuAccount` appears only in the GPU prose, not with the deploy params. | deployment.rst's SLURM section names `slurmAccount` and `slurmGpuAccount` together. |
| 5 | docs | engcyc_metagenomics.rst | "delete its two read rows" does not name them (`zipped_forward_short_reads`, `zipped_reverse_short_reads`). | The doc names both rows. |
| 6 | design | results, collect | A run's `results/` holds `ref-*` folders for the references, so collecting it copied 204 GB of reference databases beside 16 GB of analysis output. | The references case names the built databases as targets so the run keeps them in the cache, and every target published to `results/`. A target whose step reads no sample now publishes under `results/references/`, as a setup run's do, and `msm workflow collect` and the GUI's collect leave that folder out. `--include-references` copies it. |
| 7 | ok | fir full | Clean. engcyc_prep_references set up (48 steps, 0 failed), then engcyc_metagenomics on SRR9658108, short case, default targets: 469 steps, 0 failed, through the GUI. The new iPHoP route: `iphop_add_to_db` 3 min (the de novo tree took 16 h), `iphop_predict` 17 min. | — |
| 8 | bug | fir GUI, set up | The first setup run failed at staging: the GUI had not finished writing `task.yml`. The retry succeeded. | Not a save: a workflow made from a template re-solves once on first open to stamp its fingerprint, and a solve deletes `task.yml` before it writes the new one. "set up" was clicked inside that window. The launch routes refuse while a solve of the workflow is running (`gui/api.py` `_runnable`), and the stage panel's three launch buttons stay disabled while the page solves. |
| 9 | GUI | fir GUI, recipe | After a GUI reload, the short case lost its SRA row and the agent re-entered it. | Not lost on save or load. Every case tab listed every row of the workflow, and the hybrid case's rows came first: the agent edited hybrid's `read_pair` row (it noted the value `hybrid_1`) and deleted hybrid's read rows, and removing the hybrid case then dropped the rows only it read. A case tab now lists only the rows that case reads, with their ancestors. A button shows the other cases' rows for funnelling one in. |
| 10 | GUI | fir run page | The steps panel read "178 of 266 steps complete" while Nextflow reported 469 succeeded. | Two units, and a split step. 266 was the plan's steps plus one extra row per `_cached` twin process: a cache hit runs as the step's twin, so its tasks fell outside the step and the step read "not started". Twin tasks now count toward their step, and the line reads "N of M steps complete · K tasks succeeded", K matching Nextflow's succeeded count. |
| 11 | GUI | fir stage panel | "1 step need a GPU" stayed after the `gpus` param was saved. | The warning read only the solve's record of GPU steps and never checked for GPUs. It now shows only while no `gpus` is listed in the run params, the agent's default params or the preset. It reads "1 step needs". |
| 12 | docs | collect | The docs name only `workflow collect --dest`. The GUI's "collect results" button is undocumented. It copied 1.1 TB, references included (build 22 predates row 6). | gui.rst documents the button: it copies into the run's `outputs` folder and leaves `references/` out, with no option to include it. `--include-references` and `--dest` stay CLI-only, and lifecycle_recipes.rst and tool_reference.rst say so. Row 6 covers the size. |
