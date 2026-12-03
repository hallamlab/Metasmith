"""Render the docs' DAG figures into docs/metasmith/source/_static.

Each figure plans the same workflow as its tutorial, with no worker and no run.
Usage: python render_dags.py WORK_DIR [CONTAINER]
CONTAINER names a local metasmith image when this tree's version has none on quay.
"""
import dataclasses
import shutil
import sys
from pathlib import Path

from metasmith.gui.stdlib import clone_stdlib
from metasmith.python_api import (
    Agent, Runtime, Source,
    DataInstanceLibrary, DataTypeLibrary, Plan, TargetBuilder, Template,
    TransformInstanceLibrary,
)
from metasmith.agents.spec import CaseViews, plan_views

HERE = Path(__file__).resolve().parent
STATIC = HERE.parent / "source/_static"
RESOURCES = HERE.parents[2] / "src/metasmith/example_resources"
ACCESSIONS = {"DH10b": "GCF_000019425.1", "K12": "GCF_000005845.2", "EPI300": "GCF_049667475.1"}
GEOQUERY_SOURCES = ["geoquery::cop_dem_glo30_table", "geoquery::esa_worldcover_table", "geoquery::gbif_table"]
ANI_TYPES = """\
types:
    table:
        properties:
            _: average nucleotide identity table
            ext: tsv
    fastani.oci:
        properties:
            _: url for fastani container image
"""


def pangenome_givens(smith):
    givens = smith.PoolGivens()
    group = givens.Value("pangenome.json", {"logistics": "pangenome"}, "pangenome::pangenome")
    for name, accession in ACCESSIONS.items():
        genome = givens.Value(f"{name}_name", name, "ncbi::genome_name", parents=[group])
        givens.Value(f"{name}_accession", accession, "ncbi::assembly_accession", parents=[genome])
    return givens


def type_paths(mlib: Path) -> list[Path]:
    return [mlib / f"data_types/{n}.yml" for n in ["ncbi", "sequences", "pangenome"]]


def plan(inputs, resources, transforms, target):
    targets = TargetBuilder()
    targets.Add(target)
    task = plan_views([CaseViews("case", list(inputs.AsSamples("ncbi::assembly_accession")), [], targets)],
                      resources=resources, transforms=transforms)
    assert task.ok, task.plan.dropped_targets
    return task


def pangenome(smith, work: Path, mlib: Path):
    inputs = pangenome_givens(smith).Build(work / "3pangenome.xgdb", type_library_paths=type_paths(mlib))
    resources = [DataInstanceLibrary.Load(mlib / f"resources/{n}") for n in ["env", "lib"]]
    transforms = [TransformInstanceLibrary.Load(mlib / f"transforms/{n}") for n in ["logistics", "pangenome"]]
    return plan(inputs, resources, transforms, "pangenome::heatmap")


def ani(smith, work: Path, mlib: Path):
    types_path = work / "ani_types.yml"
    types_path.write_text(ANI_TYPES)
    ani_types = DataTypeLibrary.Load(types_path)
    contracts = TransformInstanceLibrary(work / "ani_transforms")
    contracts.AddTypeLibrary(lib=ani_types, namespace="ani")
    contracts.AddTypeLibrary(mlib / "data_types/sequences.yml")
    contracts.AddTypeLibrary(mlib / "data_types/pangenome.yml")
    contracts.AddTypeLibrary(mlib / "data_types/ncbi.yml")
    shutil.copy(RESOURCES / "transforms/fastani.py", work / "ani_transforms/fastani.py")
    contracts.AddStub("fastani")  # registers the file, as in the tutorial
    contracts.Save()

    givens = pangenome_givens(smith)
    givens.Value("fastani.oci", "docker://staphb/fastani:1.34", "ani::fastani.oci")
    inputs = givens.Build(work / "ani_test_inputs.xgdb", type_library_paths=type_paths(mlib), types={"ani": ani_types})
    resources = [DataInstanceLibrary.Load(mlib / "resources/env"), *inputs.AsSamples("ani::fastani.oci")]
    transforms = [TransformInstanceLibrary.Load(mlib / "transforms/logistics"), contracts]
    return plan(inputs, resources, transforms, "ani::table")


def geoquery(smith, work: Path, mlib: Path):
    (template,) = [t for t in Template.Discover(mlib) if t.name == "geoquery_from_aoi_table"]
    (case,) = template.cases
    givens = smith.PoolGivens()
    givens.Add(RESOURCES / "tutorials/geoquery_aois.kml", case.sample_type, name="geoquery_aois/aoi_table")
    inputs = givens.Build(work / "inputs.xgdb", type_library_paths=[mlib / "data_types/geoquery.yml"])
    # Three sources, as in the tutorial's narrowing step: all 73 lanes share this shape.
    targets = [dict(t, set={**t["set"], "members": GEOQUERY_SOURCES}) if isinstance(t, dict) else t
               for t in case.target_types]
    task = Plan([dataclasses.replace(case, input_library=inputs, target_types=targets)],
                template.transform_libraries, template.resource_libraries)
    assert task.ok, task.plan.dropped_targets
    return task


FIGURES = {"dag_pangenome": pangenome, "dag_ani": ani, "dag_geoquery": geoquery}


def main(work: Path, container: str | None):
    mlib = Path(clone_stdlib(work)["path"])
    smith = Agent(home=Source.FromLocal(work / "msm_home"), runtime=Runtime.DOCKER,
                  **({"container": container} if container else {}))
    smith.Deploy()
    smith.DeployDevOverlay()  # plan with this source tree's engine
    for name, build in FIGURES.items():
        folder = work / name
        folder.mkdir(exist_ok=True)
        task = build(smith, folder, mlib)
        task.plan.RenderDAG(STATIC / name, theme="light", background=True)
        print(f"{name}: {len(task.plan.steps)} steps")


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else None)
