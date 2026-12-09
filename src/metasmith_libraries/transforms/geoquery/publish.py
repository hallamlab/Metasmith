"""Assemble the dataset folder: a CSV per source, the integrated tables, gaps, dictionaries and a README."""
import re

from metasmith.python_api import *

lib      = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model    = Transform()
image    = model.AddRequirement(lib.GetType("env::geoquery.env"))
table    = model.AddRequirement(lib.GetType("geoquery::aoi_table"))
aois     = model.AddRequirement(lib.GetType("geoquery::aois"), parents={table})
source   = lib.GetType("geoquery::source_table")
sources  = [t for _, t in lib.types["geoquery"] if t.IsA(source) and t.properties != source.properties]
tables   = model.AddRequirement(source, parents={aois}, variadic=True, default=sources)
long_    = model.AddRequirement(lib.GetType("geoquery::observations_long"), parents={table})
wide     = model.AddRequirement(lib.GetType("geoquery::features_wide"), parents={table})
coverage = model.AddRequirement(lib.GetType("geoquery::coverage"), parents={table})
gaps     = model.AddRequirement(lib.GetType("geoquery::gaps"), parents={table})
dataset  = model.AddProduct(lib.GetType("geoquery::dataset"))
FLAGS = {table: "aoi-table", aois: "aois", long_: "observations-long", wide: "features-wide",
         coverage: "coverage", gaps: "gaps"}


def protocol(context: ExecutionContext):
    env = context.Input(image).local.read_text()
    tag = re.search(r"^container:\s*(?:docker://)?(\S+)", env, re.M).group(1)
    args = [f"--{flag} {context.Input(dep).container}" for dep, flag in FLAGS.items()]
    args.append("--tables " + " ".join(str(t.path.container) for t in context.Inputs(tables)))
    out = context.Output(dataset)
    context.ExecWithEnv(env=image, cmd=f"python -m geoquery.publish {' '.join(args)} --image {tag} --out dataset")
    context.LocalShell(f"mv dataset {out.local}")
    return ExecutionResult(manifest=[{dataset: out.local}], success=(out.local / "README.md").exists())


TransformInstance(
    protocol=protocol, model=model, group_by=table,
    resources=Resources(cpus=1, memory=Size.GB(2), duration=Duration(minutes=10)),
)
