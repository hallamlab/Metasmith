from metasmith.python_api import *

lib   = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()

image   = model.AddRequirement(lib.GetType("env::python_for_data_science.env"))
orfs    = model.AddRequirement(lib.GetType("sequences::orfs"))
# A target names the lanes as a set, which must be one of fe.LANE_SETS (full runs
# chosen_4, lite lite_4); with none named it runs lite_4. The lanes alone, so a fosmid
# pool reaches this from bare ORFs.
lanes   = model.AddRequirement(lib.GetType("annotation::metabolic_lane_table"), parents={orfs}, variadic=True,
                               default=[lib.GetType(f"annotation::{l}_lane_table") for l in ("kofam", "deepec", "uniref50", "pbert")])
bridge  = model.AddRequirement(lib.GetType("ref::mnxr_lookup"))
calib   = model.AddRequirement(lib.GetType("ref::lane_calibration"))
ev_lib  = model.AddRequirement(lib.GetType("lib::fabfos_evidence.py"))
gpr_lib = model.AddRequirement(lib.GetType("lib::fabfos_gpr"))
out_gpr = model.AddProduct(lib.GetType("annotation::gpr_table"))

def protocol(context: ExecutionContext):
    iorfs = context.Input(orfs)
    iout  = context.Output(out_gpr)
    members = context.Inputs(lanes)
    cmd = f"""
            python3 {context.Input(gpr_lib).container}/gpr_table.py \
            --ev-lib {context.Input(ev_lib).container} \
            --annotation-table {" ".join(str(m.path.container) for m in members)} \
            --orfs {iorfs.container} \
            --bridge {context.Input(bridge).container} \
            --calibration {context.Input(calib).container} \
            --lanes {",".join(m.type_name.split("::")[-1].removesuffix("_lane_table") for m in members)} \
            --source {iorfs.local.stem} \
            --out {iout.container}
    """
    context.ExecWithEnv(env=image, cmd=cmd)

    return ExecutionResult(
        manifest=[{out_gpr: iout.local}],
        success=iout.local.exists() and iout.local.stat().st_size > 0,
    )


TransformInstance(
    protocol=protocol,
    model=model,
    group_by=orfs,
    resources=Resources(cpus=2, memory=Size.GB(16), duration=Duration(hours=1)),
)
