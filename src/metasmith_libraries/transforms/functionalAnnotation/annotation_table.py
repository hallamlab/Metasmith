from metasmith.python_api import *

lib   = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()

image   = model.AddRequirement(lib.GetType("env::python_for_data_science.env"))
asm     = model.AddRequirement(lib.GetType("sequences::assembly"))
ev_lib  = model.AddRequirement(lib.GetType("lib::fabfos_evidence.py"))
gpr_lib = model.AddRequirement(lib.GetType("lib::fabfos_gpr"))

# The lanes are a set the template names, lite_4's lanes when it names none; a lane any
# other tool reads still runs for it.
# Parented to the assembly: the contig lanes descend from it and not from the ORF set.
tables  = model.AddRequirement(lib.GetType("annotation::annotation_lane_table"), parents={asm}, variadic=True,
                               default=[lib.GetType(f"annotation::{l}_lane_table") for l in ("kofam", "deepec", "uniref50", "pbert")])
out = model.AddProduct(lib.GetType("annotation::annotation_table"))


def protocol(context: ExecutionContext):
    iout = context.Output(out)
    context.ExecWithEnv(env=image, cmd=f"""
        python3 {context.Input(gpr_lib).container}/annotation_table.py \
            --ev-lib {context.Input(ev_lib).container} \
            --table {" ".join(str(m.path.container) for m in context.Inputs(tables))} \
            --out {iout.container}
    """)
    return ExecutionResult(
        manifest=[{out: iout.local}],
        success=iout.local.exists() and iout.local.stat().st_size > 0,
    )


TransformInstance(
    protocol=protocol,
    model=model,
    # The assembly, not the ORFs: the contig lanes descend from it and not from the ORF
    # set, and a slot parented to anything but the key collects every candidate.
    group_by=asm,
    resources=Resources(cpus=1, memory=Size.GB(16), duration=Duration(hours=1)),
)
