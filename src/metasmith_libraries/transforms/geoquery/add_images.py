"""Add the images the metrics come from to the published dataset, under rasters/."""
from metasmith.python_api import *

lib     = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model   = Transform()
image   = model.AddRequirement(lib.GetType("env::geoquery.env"))
table   = model.AddRequirement(lib.GetType("geoquery::aoi_table"))
aois    = model.AddRequirement(lib.GetType("geoquery::aois"), parents={table})
dataset = model.AddRequirement(lib.GetType("geoquery::dataset"), parents={table})
source  = lib.GetType("geoquery::source_images")
sources = [t for _, t in lib.types["geoquery"] if t.IsA(source) and t.properties != source.properties]
images  = model.AddRequirement(source, parents={aois}, variadic=True, default=sources)
merged  = model.AddProduct(lib.GetType("geoquery::dataset_with_images"))


def protocol(context: ExecutionContext):
    folders = " ".join(str(f.path.container) for f in context.Inputs(images))
    out = context.Output(merged)
    context.ExecWithEnv(env=image, cmd=f"python -m geoquery.add_images --dataset {context.Input(dataset).container} --images {folders} --out dataset")
    context.LocalShell(f"mv dataset {out.local}")
    return ExecutionResult(manifest=[{merged: out.local}], success=(out.local / "README.md").exists())


TransformInstance(
    protocol=protocol, model=model, group_by=table,
    resources=Resources(cpus=1, memory=Size.GB(2), duration=Duration(minutes=30)),
)
