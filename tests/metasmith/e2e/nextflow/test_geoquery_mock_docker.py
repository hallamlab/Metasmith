# The geoquery template on a docker agent whose `docker` is fixtures/mock_docker, so the deploy,
# the msm wrapper, the bootstrap, the relay and the run driver all run on this host. The image's
# geoquery package is fixtures/mock_geoquery, which downloads nothing.

import csv
import dataclasses
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from metasmith.constants import MODULE_PATH
from metasmith.python_api import Agent, Plan, Runtime, Source, Template

from tests.metasmith.e2e.nextflow.harness import host_nextflow

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"
SOURCES = ["cop_dem_glo30", "esa_worldcover", "gbif"]
AOI = {"type": "FeatureCollection", "features": [{
    "type": "Feature", "properties": {"name": "site"},
    "geometry": {"type": "Polygon", "coordinates": [[[-123.3, 49.2], [-123.2, 49.2], [-123.2, 49.3], [-123.3, 49.2]]]},
}]}


def test_geoquery_runs_on_a_docker_agent_without_docker(tmp_path, request, metasmith_libraries_root):
    relay = os.environ.get("MSM_MOCK_RELAY")
    if host_nextflow() is None or not relay:
        pytest.skip("needs nextflow and MSM_MOCK_RELAY=<an msm_relay built for this host>")
    docker_log = tmp_path / "docker.log"
    user_home = tmp_path / "user_home"
    user_home.mkdir()
    env = {
        "PATH": f"{FIXTURES / 'mock_docker'}:{Path(sys.executable).parent}:$PATH",
        "PYTHONPATH": f"{MODULE_PATH.parent}:{FIXTURES / 'mock_geoquery'}",
        "MSM_MOCK_RELAY": str(Path(relay).resolve()),
        "MSM_MOCK_DOCKER_LOG": str(docker_log),
        # Deploy makes ~/.globus and ~/.globusonline.
        "HOME": str(user_home),
    }

    (template,) = [t for t in Template.Discover(metasmith_libraries_root) if t.name == "geoquery_from_aoi_table"]
    (case,) = template.cases
    aoi = tmp_path / "site.geojson"
    aoi.write_text(json.dumps(AOI))

    worker = Agent(
        home=Source.FromLocal(tmp_path / "msm_home"), runtime=Runtime.DOCKER,
        setup_commands=[f'export {k}="{v}"' for k, v in env.items()],
    )
    request.addfinalizer(lambda: subprocess.run("./relay/msm_relay stop", shell=True, cwd=worker.home.GetPath()))
    worker.Deploy()
    mark = Path(worker.home.GetPath()) / "task_cache/journal_mode"
    assert mark.exists() == (sys.platform == "darwin")

    givens = worker.PoolGivens()
    givens.Add(aoi, case.sample_type, name="site/aoi_table")
    inputs = givens.Build(
        tmp_path / "inputs.xgdb", type_library_paths=[metasmith_libraries_root / "data_types/geoquery.yml"],
    )
    members = [f"geoquery::{s}_table" for s in SOURCES]
    targets = [dict(t, set={**t["set"], "members": members}) if isinstance(t, dict) else t for t in case.target_types]
    plan = Plan(
        [dataclasses.replace(case, input_library=inputs, target_types=targets)],
        template.transform_libraries, template.resource_libraries,
    )
    assert plan.ok, plan.plan.dropped_targets

    worker.StageWorkflow(plan, on_exist="update")
    # Sized here, so a host smaller than the plan's 8 GB step still schedules it.
    worker.RunWorkflow(plan, params={"executor": {"cpus": 4, "memory": "8 GB"}})
    result = worker.WaitForWorkflow(plan, timeout_s=600)
    assert result["status"] == "completed", result

    trace = list(csv.DictReader(worker.ReadWorkflowTrace(plan)["lines"], delimiter="\t"))
    assert {t["status"] for t in trace} == {"COMPLETED"}, trace
    assert sorted(t["name"].split("__")[1].split()[0] for t in trace) == sorted(
        ["normalise_aois", "aggregate", "publish"] + [f"fetch_{s}" for s in SOURCES]
    )

    rows = list(csv.DictReader((Path(result["run_dir"]) / "lineage.csv").open()))
    # A source that keeps its images ends a second row there, since this template publishes none.
    finished = [r for r in rows if r["geoquery::dataset"]]
    assert len(finished) == 1, rows
    (row,) = finished
    assert row["geoquery::aoi_table"] == str(aoi)
    # The mock publish copies each table it was handed into the dataset.
    dataset = Path(row["geoquery::dataset"])
    assert all((dataset / Path(row[m]).name).is_file() for m in ["geoquery::aois"] + members), row

    ran = [ln.split() for ln in docker_log.read_text().splitlines() if ln.startswith("run ")]
    assert {"metasmith", "geoquery"} <= {arg.rpartition("/")[2].partition(":")[0] for args in ran for arg in args if "quay.io" in arg}
