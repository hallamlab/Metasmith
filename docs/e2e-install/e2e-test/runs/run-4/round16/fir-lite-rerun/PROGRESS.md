# PROGRESS
- [x] Read docs: setup/install.rst, setup/gui.rst, setup/ssh.rst, setup/deployment.rst, workflows/engcyc_metagenomics.rst
- [x] ssh fir works (login1, user user, /scratch/user exists)
- [x] Installed metasmith: mamba create -n msm_env (envs/msm_env), v0.26.2
- [x] GUI running: PID 2700166, log metasmith_ws/gui.log, http://127.0.0.1:8094 (workspace metasmith_ws)
  - mamba run wrapper crashed GUI with werkzeug PackageNotFoundError; running env binary directly works (WORKAROUND)
- [x] Deployed agent beige-fir to fir (log says deployment complete)
- [ ] Run engcyc_prep_references_lite (setup)
- [ ] Run engcyc_metagenomics_lite, default targets, SRR9658108
- [ ] Collect results to ./results
- [ ] REPORT.md, CONTROL.json
Note: another run's GUI (port 8092, run-4-fir) is also running; do not touch it.
- [x] Created workflow 'spectral-pug' = engcyc_prep_references_lite; solved OK (84 steps, ~168 GB refs, 12 images)
- [x] Setup run hRaYO (U3QhuEEA) COMPLETED OK (references 219G on fir agent home)
  - NOTE: after any page reload the stage panel agent/preset selections reset; reselect them.
- [~] engcyc_metagenomics_lite running on fir as run HzbOPiKC (GUI devout-grebe-rYuGo): 209 tasks done, 0 errors (last check)
- [ ] results -> ./results
