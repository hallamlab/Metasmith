#!/usr/bin/env python3
"""Run geoquery on one AOI table with metasmith and copy the dataset folder it publishes to --out.

Needs metasmith (conda install -c conda-forge -c bioconda -c hallamlab metasmith) and Docker, by default.
--home, --runtime, --config and --params send the steps elsewhere, e.g. a Slurm cluster over ssh:

    python geoquery_run.py --aois my_aois.kml --out my_aois
    python geoquery_run.py --aois my_aois.kml --out my_aois --home ssh://cluster/scratch/me/geoquery \\
        --runtime apptainer --setup "module load apptainer" --config slurm --params slurm.yml
"""
import argparse, collections, dataclasses, json, shutil, subprocess, time
from pathlib import Path

TEMPLATE = "geoquery_from_aoi_table"
# The local preset runs 4 steps at once; fetches are network-bound, so 16 fit on a workstation.
LOCAL_PARAMS = {"executor": {"queueSize": 16}}
STDLIB_CACHE = Path.home() / ".cache" / "metasmith" / "stdlib"


def compiled_stdlib() -> Path:
    from metasmith.gui.stdlib import STDLIB_NAME, _stamp, clone_stdlib, library_module_root

    cache = STDLIB_CACHE / _stamp(library_module_root())
    if not (cache / STDLIB_NAME).exists():
        print(f"compiling the standard library into {cache}; this runs once per metasmith version and takes a few minutes")
    out = clone_stdlib(cache)
    if out.get("error"):
        raise SystemExit(out["error"])
    return Path(out["path"])


def wait(agent, task, steps: int, timeout: float) -> dict:
    from metasmith.ops.runtime import parse_trace

    start = time.monotonic()
    deadline = start + timeout
    while True:
        result = agent.WaitForWorkflow(task, timeout_s=min(60.0, max(1.0, deadline - time.monotonic())), poll_s=10.0)
        if result["status"] not in ("timeout", "missing") or time.monotonic() >= deadline:
            return {**result, "elapsed_s": time.monotonic() - start}
        states = collections.Counter(r["state"] for r in parse_trace(agent.ReadWorkflowTrace(task)["lines"]))
        print(f"{time.strftime('%H:%M')} {states['done']}/{steps} steps done, {states['running']} running, "
              f"{states['failed']} failed", flush=True)


def run(aoi_table: Path, out: Path, work: Path, sources: list[str] | None, plan_only: bool, timeout: float,
        home: str | None, runtime: str, setup: list[str], config: str | None, params: Path | dict | None):
    from metasmith.python_api import Agent, Plan, Runtime, Source, SshSource, Template

    work.mkdir(parents=True, exist_ok=True)
    root = compiled_stdlib()
    (template,) = [t for t in Template.Discover(root) if t.name == TEMPLATE]
    (case,) = template.cases
    # every target that names a set names all the lanes; --sources narrows it
    lanes = {t.removeprefix("geoquery::").removesuffix("_table"): t
             for t in next(t["set"]["members"] for t in case.target_types if isinstance(t, dict) and t.get("set"))}
    unknown = set(sources or []) - set(lanes)
    if unknown:
        raise SystemExit(f"unknown sources: {sorted(unknown)}")
    chosen = [lanes[s] for s in sources or lanes]
    targets = [t | {"set": t["set"] | {"members": chosen}} if isinstance(t, dict) and t.get("set") else t
               for t in case.target_types]

    if home and home.startswith("ssh://"):
        host, _, remote = home.removeprefix("ssh://").partition("/")
        remote = f"/{remote}"
        agent_home = SshSource(host=host, path=Path(remote)).AsSource()
        given_table = f"{remote}/inputs/{aoi_table.name}"
    else:
        host = ""
        agent_home = Source.FromLocal(Path(home) if home else work / "msm_home")
        given_table = aoi_table
    agent = Agent(home=agent_home, runtime=Runtime[runtime.upper()], setup_commands=setup)
    if not plan_only:
        agent.Deploy()
        if host:
            # Tasks that replay the home's setup_commands fail their relay check; the client still runs them.
            subprocess.run(["ssh", host, f"sed -i '/^setup_commands:/,$d' {remote}/lib/agent.yml"
                                         f" && mkdir -p {remote}/inputs"], check=True)
            subprocess.run(["rsync", "-c", str(aoi_table), f"{host}:{given_table}"], check=True)
    givens = agent.PoolGivens()
    givens.Add(given_table, case.sample_type, name=f"{out.name}/aoi_table")
    inputs = givens.Build(work / "inputs.xgdb", type_library_paths=[root / "data_types" / "geoquery.yml"])
    task = Plan([dataclasses.replace(case, input_library=inputs, target_types=targets)],
                template.transform_libraries, template.resource_libraries)
    if not task.ok:
        raise SystemExit(f"plan failed, dropped targets: {sorted(task.plan.dropped_targets)}")
    steps = len(task.plan.steps)
    print(f"plan {task.GetKey()}: {len(chosen)} sources, {steps} steps")
    if plan_only:
        return
    agent.StageWorkflow(task, on_exist="update")
    presets = agent.GetNxfConfigPresets()
    if params is None and (config or agent.default_preset or "local") == "local":
        params = LOCAL_PARAMS
    agent.RunWorkflow(task, config_file=presets.get(config, Path(config)) if config else None, params=params)
    result = wait(agent, task, steps, timeout)
    print(f"run {result['status']} after {result['elapsed_s']:.0f}s")
    if result["status"] != "completed":
        raise SystemExit("\n".join(result["tail"]))
    dataset = Path(agent.GetResultSource(task).GetPath()) / "geoquery-dataset"
    if host:
        local = work / "dataset"
        subprocess.run(["rsync", "-aL", "--delete", f"{host}:{dataset}/", f"{local}/"], check=True)
        dataset = local
    published = list(dataset.glob("*"))
    if len(published) != 1:  # a run that launched nothing can still report completed
        raise SystemExit(f"run published no dataset; see {dataset.parent}/_metadata/logs.latest")
    shutil.rmtree(out, ignore_errors=True)
    shutil.copytree(published[0], out)
    print(f"published {out}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--aois", type=Path, required=True, help="AOI table, KML or GeoJSON")
    ap.add_argument("--out", type=Path, required=True, help="dataset folder to write")
    ap.add_argument("--work", type=Path, help="metasmith work folder (default: <out>_work)")
    ap.add_argument("--sources", help="comma-separated subset of sources (default: all)")
    ap.add_argument("--plan-only", action="store_true", help="plan and stop")
    ap.add_argument("--timeout", type=float, default=4 * 3600, help="seconds to wait for the run")
    ap.add_argument("--home", help="metasmith agent home: a local path or ssh://<host>/<path> (default: <work>/msm_home)")
    ap.add_argument("--runtime", choices=["docker", "apptainer"], default="docker", help="container runtime on the home's host")
    ap.add_argument("--setup", action="append", default=[], help="shell line to run before metasmith on the home's host; repeatable")
    ap.add_argument("--config", help="Nextflow config: a metasmith preset name (local, slurm) or a config file (default: local)")
    ap.add_argument("--params", type=Path,
                    help="YAML or JSON of Nextflow params for that config, e.g. slurmAccount "
                         f"(default with the local preset: {json.dumps(LOCAL_PARAMS)})")
    a = ap.parse_args()
    out = a.out.resolve()
    run(a.aois.resolve(), out, (a.work or out.with_name(out.name + "_work")).resolve(),
        a.sources.split(",") if a.sources else None, a.plan_only, a.timeout,
        a.home, a.runtime, a.setup, a.config, a.params.resolve() if a.params else None)


if __name__ == "__main__":
    main()
