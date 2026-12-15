def alignment_transform() -> dict[str, str]:
    return {
        "alignment": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
reads = model.AddRequirement(lib.GetType("mock::reads"))
asm = model.AddRequirement(lib.GetType("mock::assembly"), parents={reads})
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    out_path = Path("aligned.bam")
    out_path.write_text("mock bam content")
    return ExecutionResult(manifest=[{out: out_path}], success=True)

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=asm,
)
'''
    }


def binner_transforms() -> dict[str, str]:
    binners = {}
    for method in ["metabat2", "maxbin2", "concoct"]:
        binners[method] = f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
asm = model.AddRequirement(lib.GetType("mock::assembly"))
bam = model.AddRequirement(lib.GetType("mock::bam"))
out = model.AddProduct(lib.GetType("mock::{method}_bins"))

def protocol(context: ExecutionContext):
    out_path = Path("bins.fa")
    out_path.write_text("mock {method} bins")
    return ExecutionResult(manifest=[{{out: out_path}}], success=True)

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=asm,
)
'''
    return binners


def identity_transform(input_type: str, output_type: str) -> dict[str, str]:
    name = f"identity_{output_type.split('::')[-1]}"
    return {
        name: f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("{input_type}"))
out = model.AddProduct(lib.GetType("{output_type}"))

def protocol(context: ExecutionContext):
    inp = context.Input(dep)
    out_path = Path("output" + Path(str(inp.local)).suffix)
    out_path.write_text(inp.local.read_text() if inp.local.exists() else "identity output")
    return ExecutionResult(manifest=[{{out: out_path}}], success=True)

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=dep,
)
'''
    }


def batched_transform(batch_size: int = 3) -> dict[str, str]:
    return {
        "batched": f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("mock::assembly"))
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    results = []
    for batch_ctx in context.AsBatch():
        out_path = batch_ctx.Output(out)
        out_path.local.write_text("batch output")
        results.append(ExecutionResult(manifest=[{{out: out_path.local}}], success=True))
    return results

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=dep,
    batch_size={batch_size},
)
'''
    }


_BRANCH_NAMES = ["a", "b", "c", "d", "e", "f", "g", "h"]


def branching_transforms(n: int = 2) -> dict[str, str]:
    if not (2 <= n <= len(_BRANCH_NAMES)):
        raise ValueError(
            f"branching_transforms: n must be in [2, {len(_BRANCH_NAMES)}], got {n}"
        )

    names = _BRANCH_NAMES[:n]
    transforms: dict[str, str] = {}

    for letter in names:
        transforms[f"produce_{letter}"] = f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("mock::assembly"))
out = model.AddProduct(lib.GetType("mock::branch_{letter}"))

def protocol(context: ExecutionContext):
    out_path = Path("branch_{letter}.txt")
    out_path.write_text("branch {letter} content")
    return ExecutionResult(manifest=[{{out: out_path}}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=dep)
'''

    dep_decls = "\n".join(
        f'dep_{letter} = model.AddRequirement(lib.GetType("mock::branch_{letter}"))'
        for letter in names
    )
    primary = names[0]
    transforms["merge"] = f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
{dep_decls}
out = model.AddProduct(lib.GetType("mock::merged"))

def protocol(context: ExecutionContext):
    out_path = Path("merged.txt")
    out_path.write_text("merged content")
    return ExecutionResult(manifest=[{{out: out_path}}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=dep_{primary})
'''
    return transforms


def shared_input_transform() -> dict[str, str]:
    return {
        "annotate_with_container": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
container = model.AddRequirement(lib.GetType("mock::container"))
asm = model.AddRequirement(lib.GetType("mock::assembly"), parents={container})
out = model.AddProduct(lib.GetType("mock::annotated"))

def protocol(context: ExecutionContext):
    out_path = Path("annotated.txt")
    out_path.write_text("annotated content")
    return ExecutionResult(manifest=[{out: out_path}], success=True)

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=asm,
)
'''
    }


def multi_product_one_group(products: int = 2) -> dict[str, str]:
    assert products >= 1, "multi_product_one_group needs at least one product"
    decls = "\n".join(
        f'out_{i} = model.AddProduct(lib.GetType("mock::slot_{i}"))'
        for i in range(products)
    )
    writes = "\n    ".join(
        f'p_{i} = Path("slot_{i}.txt"); p_{i}.write_text("slot {i} content")'
        for i in range(products)
    )
    entry = ", ".join(f"out_{i}: p_{i}" for i in range(products))
    return {
        "multi_product_one_group": f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("mock::assembly"))
{decls}

def protocol(context: ExecutionContext):
    {writes}
    return ExecutionResult(manifest=[{{{entry}}}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=dep)
'''
    }


def group_then_unfold() -> dict[str, str]:
    return {
        "group_aggregate": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
root = model.AddRequirement(lib.GetType("mock::sample_metadata"))
dep = model.AddRequirement(lib.GetType("mock::assembly"), parents={root})
out = model.AddProduct(lib.GetType("mock::grouped"))

def protocol(context: ExecutionContext):
    out_path = Path("grouped.txt")
    out_path.write_text("grouped aggregate")
    return ExecutionResult(manifest=[{out: out_path}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=root)
''',
        "unfold_batch": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("mock::grouped"))
out = model.AddProduct(lib.GetType("mock::unfolded"))

def protocol(context: ExecutionContext):
    results = []
    for batch_ctx in context.AsBatch():
        out_path = batch_ctx.Output(out)
        out_path.local.write_text("unfolded sample")
        results.append(ExecutionResult(manifest=[{out: out_path.local}], success=True))
    return results

TransformInstance(protocol=protocol, model=model, group_by=dep, batch_size=1)
''',
    }


def failing_at_slot_k(k: int = 1, slots: int = 2) -> dict[str, str]:
    assert slots >= 1, "failing_at_slot_k needs at least one slot"
    assert 0 <= k < slots, f"k={k} out of range for slots={slots}"
    slots_src = "\n".join(
        f'out_{i} = model.AddProduct(lib.GetType("mock::slot_{i}"))'
        for i in range(slots)
    )
    return {
        "failing_at_slot_k": f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("mock::assembly"))
{slots_src}

def protocol(context: ExecutionContext):
    results = []
    for i in range({slots}):
        if i == {k}:
            raise RuntimeError(f"intentional failure at slot {{i}}")
        p = Path(f"slot_{{i}}.txt")
        p.write_text(f"slot {{i}} content")
        slot_dep = locals()[f"out_{{i}}"]
        results.append(ExecutionResult(manifest=[{{slot_dep: p}}], success=True))
    return results

TransformInstance(protocol=protocol, model=model, group_by=dep)
'''
    }


def pull_container_transform(
    container_type: str = "mock::container",
    pulled_type: str = "mock::pulled",
) -> dict[str, str]:
    return {
        "pullContainer": f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
image = model.AddRequirement(lib.GetType("{container_type}"))
out = model.AddProduct(lib.GetType("{pulled_type}"))

def protocol(context: ExecutionContext):
    out_path = Path("pulled.txt")
    out_path.write_text("pulled")
    return ExecutionResult(manifest=[{{out: out_path}}], success=True)

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=image,
    cacheable=False,
)
'''
    }


def failing_transform() -> dict[str, str]:
    return {
        "failing": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("mock::assembly"))
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    raise RuntimeError("intentional test failure")

TransformInstance(protocol=protocol, model=model, group_by=dep)
'''
    }


def labelled_collection() -> dict[str, str]:
    return {
        "label_item": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
dep = model.AddRequirement(lib.GetType("mock::assembly"))
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    inp = context.Input(dep)
    out_path = Path("item.txt")
    out_path.write_text(inp.local.read_text())
    return ExecutionResult(manifest=[{out: out_path}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=dep)
''',
        "collect_labelled": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
root  = model.AddRequirement(lib.GetType("mock::sample_metadata"))
label = model.AddRequirement(lib.GetType("mock::label"), parents={root})
item  = model.AddRequirement(lib.GetType("mock::bam"), parents={label})
out   = model.AddProduct(lib.GetType("mock::merged"))

def protocol(context: ExecutionContext):
    lines = []
    for p in context.InputGroup(item):
        src = context.SourceOf(p, label)
        name = src.local.read_text().strip() if src is not None else "UNPAIRED"
        body = p.local.read_text().strip().splitlines()[0]
        lines.append(name + "\\t" + body)
    out_path = context.Output(out)
    out_path.local.write_text("\\n".join(sorted(lines)) + "\\n")
    return ExecutionResult(manifest=[{out: out_path.local}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=root)
''',
    }


# Writes back what the caller said the machine was, so a test can read the
# parameters a protocol actually received rather than the ones it was passed.
def params_transform() -> dict[str, str]:
    return {
        "params_echo": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
reads = model.AddRequirement(lib.GetType("mock::reads"))
asm = model.AddRequirement(lib.GetType("mock::assembly"), parents={reads})
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    out_path = Path("aligned.bam")
    out_path.write_text(
        f"cpus={context.params.get(\'cpus\')} "
        f"memory={context.params.get(\'memory\')} "
        f"attempt={context.params.get(\'attempt\')}"
    )
    return ExecutionResult(manifest=[{out: out_path}], success=True)

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=asm,
)
'''
    }


# Asks which input its assembly descends from, which is what a collecting transform does
# to recover a sample label. It needs the slot channels and the per-item provenance that a
# compiled workflow gets from the orchestrator and a direct run has to synthesise.
def provenance_transform() -> dict[str, str]:
    return {
        "provenance_echo": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
reads = model.AddRequirement(lib.GetType("mock::reads"))
asm = model.AddRequirement(lib.GetType("mock::assembly"), parents={reads})
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    src = context.SourceOf(context.Input(asm), reads)
    out_path = Path("aligned.bam")
    out_path.write_text("NONE" if src is None else src.local.name)
    return ExecutionResult(manifest=[{out: out_path}], success=True)

TransformInstance(
    protocol=protocol,
    model=model,
    group_by=asm,
)
'''
    }


# One step of any shape. `requires` maps a variable name to its type and the names of the
# requirements it descends from, in declaration order.
def _requirements(requires: dict[str, tuple[str, list[str]]]) -> str:
    return "\n".join(
        f'{var} = model.AddRequirement(lib.GetType("{dtype}")'
        + (f", parents={{{', '.join(parents)}}})" if parents else ")")
        for var, (dtype, parents) in requires.items()
    )


def fork_transform(
    name: str, requires: dict[str, tuple[str, list[str]]],
    groups: list[dict[str, str]], group_by: str,
) -> dict[str, str]:
    # Each group is one possible outcome, as {var: dtype}. A var named in
    # several groups is one shared product.
    decls: list[str] = []
    made: dict[str, str] = {}
    for i, g in enumerate(groups):
        if i:
            decls.append("model.NewProductGroup()")
        for var, dtype in g.items():
            if var in made:
                assert made[var] == dtype, f"{var} is {made[var]} in an earlier group"
                decls.append(f"model.AddProduct({var})")
            else:
                made[var] = dtype
                decls.append(f'{var} = model.AddProduct(lib.GetType("{dtype}"))')
    writes = "\n    ".join(f'p_{v} = Path("{name}_{v}.out"); p_{v}.write_text("{name} {v}")' for v in made)
    manifest = ", ".join("{" + ", ".join(f"{v}: p_{v}" for v in g) + "}" for g in groups)
    return {
        name: f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
{_requirements(requires)}
{chr(10).join(decls)}

def protocol(context: ExecutionContext):
    {writes}
    return ExecutionResult(manifest=[{manifest}], success=True)

TransformInstance(protocol=protocol, model=model, group_by={group_by})
'''
    }


def step_transform(
    name: str, requires: dict[str, tuple[str, list[str]]], product: str, group_by: str,
    may_be_empty: bool = False,
) -> dict[str, str]:
    reqs = _requirements(requires)
    return {
        name: f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
{reqs}
out = model.AddProduct(lib.GetType("{product}"))

def protocol(context: ExecutionContext):
    out_path = Path("{name}.out")
    out_path.write_text("{name}")
    return ExecutionResult(manifest=[{{out: out_path}}], success=True)

TransformInstance(protocol=protocol, model=model, group_by={group_by}{", may_be_empty=[out]" if may_be_empty else ""})
'''
    }


def variadic_aggregator(
    name: str, members: dict[str, str], product: str, anchor: str, default: dict[str, list[str]] | None = None,
) -> dict[str, str]:
    # One variadic input per entry of `members` (input name -> member type), each anchored to `anchor`, with the
    # default member types `default` gives it; writes one line per member it read, input by input.
    default = default or {}
    inputs = "\n".join(
        f'{n} = model.AddRequirement(lib.GetType("{t}"), parents={{anchor}}, variadic=True'
        + f', default=[{", ".join(f"lib.GetType({m!r})" for m in default.get(n, []))}]'
        + ")"
        for n, t in members.items()
    )
    return {
        name: f'''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
anchor = model.AddRequirement(lib.GetType("{anchor}"))
{inputs}
out = model.AddProduct(lib.GetType("{product}"))

def protocol(context: ExecutionContext):
    out_path = context.Output(out).local
    out_path.write_text("".join(f"{{m.type_name}}\\n" for v in [{", ".join(members)}] for m in context.Inputs(v)))
    return ExecutionResult(manifest=[{{out: out_path}}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=anchor)
'''
    }
