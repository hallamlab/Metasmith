"""Run the geoquery template on one AOI table, in this folder, and link the dataset as ./dataset.

usage: python geoquery_run.py <aois.kml|aois.geojson> [--queue N]

The steps are the ones the geoquery tutorial walks through: copy and compile the standard
library, deploy a local Docker worker, then give the template the AOI table and run it.
"""
import argparse
from pathlib import Path

from metasmith.gui.stdlib import clone_stdlib
from metasmith.python_api import Agent, Runtime, Source, Template

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("aois", type=Path)
ap.add_argument("--queue", type=int, default=16, help="steps that run at the same time")
a = ap.parse_args()

workspace = Path.cwd()
aois = a.aois.resolve()
mlib = Path(clone_stdlib(workspace)["path"])
(template,) = [t for t in Template.Discover(mlib) if t.name == "geoquery_from_aoi_table"]

worker = Agent(home=Source.FromLocal(workspace / "msm_home"), runtime=Runtime.DOCKER)
worker.Deploy()
result = template.Run(
    worker, {"geoquery::aoi_table": aois},
    params={"executor": {"queueSize": a.queue}}, timeout_s=6 * 3600, poll_s=30,
)
print(result["steps"], "steps,", result["status"])
(dataset,) = (Path(result["results"]) / "geoquery-dataset").iterdir()
link = workspace / "dataset"
link.unlink(missing_ok=True)
link.symlink_to(dataset)
print(f"{link} -> {dataset}")
