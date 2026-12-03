"""Run the geoquery template on one AOI table, in this folder, and link the dataset as ./dataset.

usage: python geoquery_run.py <aois.kml|aois.geojson> [--queue N]

The steps are the ones the geoquery tutorial walks through: copy and compile the standard
library, deploy a local Docker worker, register the AOI table, plan, run and wait.
"""
import argparse
import dataclasses
from pathlib import Path

from metasmith.gui.stdlib import clone_stdlib
from metasmith.python_api import Agent, Plan, Runtime, Source, Template

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("aois", type=Path)
ap.add_argument("--queue", type=int, default=16, help="steps that run at the same time")
a = ap.parse_args()

workspace = Path.cwd()
aois = a.aois.resolve()
mlib = Path(clone_stdlib(workspace)["path"])
(template,) = [t for t in Template.Discover(mlib) if t.name == "geoquery_from_aoi_table"]
(case,) = template.cases

worker = Agent(home=Source.FromLocal(workspace / "msm_home"), runtime=Runtime.DOCKER)
worker.Deploy()
givens = worker.PoolGivens()
givens.Add(aois, case.sample_type, name=f"{aois.stem}/aoi_table")
inputs = givens.Build(workspace / f"{aois.stem}_inputs.xgdb",
                      type_library_paths=[mlib / "data_types/geoquery.yml"])

task = Plan([dataclasses.replace(case, input_library=inputs)],
            template.transform_libraries, template.resource_libraries)
assert task.ok, task.plan.dropped_targets
print(len(task.plan.steps), "steps", flush=True)

worker.StageWorkflow(task, on_exist="update")
worker.RunWorkflow(task, params={"executor": {"queueSize": a.queue}})
result = worker.WaitForWorkflow(task, timeout_s=6 * 3600, poll_s=30)
print(result["status"])
(dataset,) = (Path(worker.GetResultSource(task).GetPath()) / "geoquery-dataset").iterdir()
link = workspace / "dataset"
link.unlink(missing_ok=True)
link.symlink_to(dataset)
print(f"{link} -> {dataset}")
