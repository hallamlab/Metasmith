from __future__ import annotations

import itertools
import json
import os
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import yaml

from ...caching.footprint import DELETED_LOG, FOOTPRINT_FILE, PROBE_LOG, SKIP_FILE
from ...caching.keys import LIN_PAYLOAD_VERSION
from ...caching.layout import default_cache_root
from ...constants import AgentPaths
from ...env import ContainerDef, Environment, Rootfs, Runtime
from ...logging import Log
from ..libraries import DataInstance, GPU_LABEL, Gpus, ResolveEnvImage
from ..lineage import LinPayload
from ..paths import PathMap
from ..solver import Endpoint
from .steps import PULL_TRANSFORM, WorkflowStep


METADATA_FILE = ".command.metadata"
BIND_FILE = ".command.binds"
# One JSON line per batch member, written by the task after its protocol ran:
# what the member was keyed on, whether it was promoted, and what it produced.
CACHE_RECORD_FILE = ".command.cache"
# One JSON line per member the orchestrator served from a shard.
CACHE_HITS_LOG = "_metasmith/cache_hits.jsonl"
DEFAULT_CACHE_HELPER = ("python", "-m", "metasmith.caching.invocation")
GIVEN_PER_FN = 50


def AssertBindPathsAreShellSafe(paths: Iterable[Path], step_name: str):
    for p in paths:
        if any(c.isspace() for c in str(p)):
            raise ValueError(
                f"cannot mount external path [{p}] for step [{step_name}]:"
                " bind paths must not contain whitespace"
            )


LIN_ECHO_EXPR = (
    f"${{Orchestrator.JsonforEcho([v:{LIN_PAYLOAD_VERSION}, entries:index])}}"
)

def _reserved_keys_groovy(multi_case: bool) -> str:
    # A single-case run never carries CASES, and leaving it out keeps its staged text unchanged.
    keys = LinPayload.RESERVED_KEYS if multi_case else LinPayload.RESERVED_KEYS - {LinPayload.CASES_KEY}
    return "[" + ", ".join(f"'{k}'" for k in sorted(keys)) + "]"

def branch_name_pattern(branch_idx: int) -> "re.Pattern[str]":
    return re.compile(rf"^\d+-\d+-{branch_idx + 1}\.")


def NextflowProcessName(order: int, transform_name) -> str:
    name = str(transform_name).replace('/', '_')
    return f"p{order:02}__{name}"


def CachedProcessName(process_name: str) -> str:
    return f"{process_name}_cached"


TWIN_SRC, TWIN_DST = "@src@", "@dst@"


def TwinHomeBash() -> str:
    """Bash that sets `h` to the agent home as the twin's own work dir spells it."""
    return f'h="${{PWD%/{AgentPaths.STAGED}/*}}"'


def TwinPlaceBash(external_home: Path, src: str = TWIN_SRC, dst: str = TWIN_DST) -> str:
    """Bash that places one shard product at `dst`, after `TwinHomeBash` set `h`.

    An empty `src` is a product a run deleted from the shard: its readers all hit,
    so an empty file under its name is all the twin owes downstream.
    """
    # A driver container binds the agent home at its host path and again at /msm_home. The two
    # binds share a device, yet a hard link between them fails with EXDEV, so the shard is linked
    # through the bind the work dir sits on first. A directory cannot be hard linked, so its files
    # are (`cp -al`), and a partial tree is cleared before the next try. A copy costs a product's
    # bytes twice, so say so.
    return (
        f"m='{src}'; v=\"$h${{m#'{external_home}'}}\";"
        f" if [ -z \"$m\" ]; then touch '{dst}'; else"
        f" ln -f \"$v\" '{dst}' 2>/dev/null || ln -f \"$m\" '{dst}' 2>/dev/null"
        f" || cp -al \"$v\" '{dst}' 2>/dev/null"
        f" || {{ rm -rf '{dst}'; cp -al \"$m\" '{dst}' 2>/dev/null; }}"
        f" || {{ rm -rf '{dst}'; echo \"cache hit copied, not linked: $m\" >&2; cp -r \"$m\" '{dst}'; }};"
        f" fi"
    )


def _groovy_literal_text(bash: str) -> str:
    return bash.replace("\\", "\\\\").replace('"', '\\"').replace("$", "\\$")


@dataclass
class NextflowGenContext:
    workflow_file: str
    work_dir: Path
    external_work: Path
    home_dir: Path
    external_home: Path
    runtime: Runtime
    resources_file: str
    external_home_var: str = "${params.home}"
    external_work_var: str = "${params.workspace}"
    bootstrap_var: str = "${params.bootstrap_def}"
    cache_root: Path | None = None
    cache_helper: tuple[str, ...] = DEFAULT_CACHE_HELPER
    rootfs: "Rootfs|None" = None

def _read_env_declarations(step) -> dict[str, dict[str, str]|None]:
    return _env_file_declarations(
        (inst, dep.key) for dep in getattr(step.transform, "_env_deps", [])
        for inst in step.dependency_map.get(dep, [])
    )


def _env_file_declarations(insts: Iterable[tuple[DataInstance, str]]) -> dict[str, dict[str, str]|None]:
    # Keyed by the resource file name; the value maps `container` / `conda` to what that
    # world resolves to, through the same `ResolveEnvImage` execution uses. A resource
    # that cannot be read is `None` -- UNKNOWN, which the preflight must not read as
    # absent, or a workspace staged before the resource landed fails for the wrong reason.
    found: dict[str, dict[str, str]|None] = {}
    for inst, fallback in insts:
        try:
            p = inst.ResolvePath()
            name = Path(p).name
            if name in found: continue
            with open(p) as f:
                content = f.read()
            parsed = yaml.safe_load(content)
        except Exception:
            found[Path(str(getattr(inst, "dtype_name", fallback))).name] = None
            continue
        if isinstance(parsed, dict):
            found[name] = {
                key: ResolveEnvImage(content, runtime, p)
                for key, runtime in (("container", Runtime.APPTAINER), ("conda", Runtime.MAMBA))
                if parsed.get(key)
            }
        else:
            # A legacy bare-URI (*.oci) resource is a container image and nothing
            # else; asking `ResolveEnvImage` for its conda form returns the same URI.
            found[name] = {"container": ResolveEnvImage(content, Runtime.APPTAINER, p)}
    return found


def _pulled_images(step) -> list[str]:
    found = _env_file_declarations((inst, PULL_TRANSFORM) for inst in step.uses)
    return sorted({d["container"] for d in found.values() if d and d.get("container")})

_REF_NAMESPACE = "ref::"
_ENV_NAMESPACE = "env::"


def _dtype_names(step, deps) -> set[str]:
    return {
        str(getattr(inst, "dtype_name", d.key))
        for d in deps for inst in step.dependency_map.get(d, [])
    }


def DownloadSteps(plan) -> list:
    """The steps of `plan` that fetch a reference artifact from the internet.

    A step qualifies when everything it produces is a `ref::` type and
    everything it consumes is an `env::` one -- it takes no sample input, so
    there is nothing for it to do but fetch. That is worth saying out loud
    before a run starts: the difference between a workflow that finishes in
    twenty-five minutes and one that spends ninety on databases is whether the
    input set carried them, and nothing else announces it.
    """
    found = []
    for step in plan.steps:
        produces = [d for g in step.transform.model.produces for d in g]
        requires = list(step.transform.model.requires)
        made = _dtype_names(step, produces)
        taken = _dtype_names(step, requires)
        if not made or not taken:
            continue
        if all(n.startswith(_REF_NAMESPACE) for n in made) and \
                all(n.startswith(_ENV_NAMESPACE) for n in taken):
            found.append(step)
    return found


# Image pulls, in the resources file. They run on the driver's host (`xlocalx`), where
# a preset retries a failed step once and then ignores it. A pull that fails must stop
# the run instead: every step that reads its env waits on it (`Orchestrator.after`),
# and an ignored pull would end the run with those steps never started. `finish` lets
# the downloads already running complete. The launch checks the store and names the
# pulls to run in PULLS_FILE. How many fetch at once is pullContainer's to cap, since
# each pull is a process of its own.
PULL_RESOURCES = [
    "errorStrategy = { task.attempt < 2 ? 'retry' : 'finish' }",
]

# Written by each launch: the orders of the pull steps whose image is missing from the
# store. Without it every pull runs.
PULLS_FILE = "workflow.pulls.json"

_SCRATCH_ONLY = '[ "\\$__msm_wd" = "\\$PWD" ] ||'


def _slot(i: int) -> str:
    return f"_{i+1:02}"


def _copy_inputs_line(step, used_archetypes) -> list[str]:
    # In scratch, replace each staged symlink with a real copy so the tool reads
    # node-local disk. Bootstrap sees a real file under the staged name and
    # points the tool at it. A failed copy fails the task, which then retries.
    # The transform library is asked too: a reference library compiled before a
    # type gained `stage: link` carries a type file without it.
    def _linked(x) -> bool:
        return any(
            lib is not None and lib.IsLinked(x.dtype_name)
            for lib in (step.transform_library, x.parent_lib)
        )
    slots = [
        f"${{{_slot(i)}}}" for i, x in enumerate(used_archetypes) if not _linked(x)
    ]
    if not slots:
        return []
    return [
        f'{_SCRATCH_ONLY} for f in {" ".join(slots)}; do'
        ' [ ! -L "\\$f" ] || { cp -rL "\\$f" "\\$f.msm_copy" && rm "\\$f" && mv "\\$f.msm_copy" "\\$f"; } || exit 1;'
        ' done'
    ]


def _dep_type_name(step, dep) -> str:
    """The declared name of a slot's type, for the branch that has no instance.

    get_io_signature indexes dependency_map directly, so a produced slot always
    has one by the time this runs; this is the belt to that brace. A dep that
    carries lineage signs differently from the bare type it was declared from
    and will not be found, which is a missing name rather than an error.
    """
    lib = getattr(step, "transform_library", None)
    if lib is None:
        return ""
    try:
        return lib.GetName(dep)
    except KeyError:
        return ""


def prepare_nextflow(task, context: NextflowGenContext):
    TAB = "\t"
    downloads = DownloadSteps(task.plan)
    if downloads:
        Log.Info(
            f"[{len(downloads)}] step(s) in this plan fetch a reference"
            f" database rather than reading one that was given:"
            f" {', '.join(s.transform.name for s in downloads)}"
        )
    def _strip_var(s: str):
        return s[2:-1]
    if context.cache_root is None:
        context.cache_root = default_cache_root(context.external_home)
    cache_decisions = task._compute_cache_decisions(context)
    path_map = PathMap(
        extern_home=context.external_home,
        task_key=context.external_work.name,
    )
    bootstrap = [
        f"{_strip_var(context.bootstrap_var)} = '''",
        f"CONTAINER={context.home_dir}",
        f"DIRECT={context.external_home}",
        "function bootstrap {",
        TAB+f"if [ -e $CONTAINER ]; then",
        TAB+TAB+f"$CONTAINER/lib/msm_bootstrap $@",
        TAB+f"elif [ -e $DIRECT ]; then",
        TAB+TAB+f"$DIRECT/lib/msm_bootstrap $@",
        TAB+f"else",
        TAB+TAB+'echo "critical error: could not find metasmith bootstrap script"',
        TAB+f"fi",
        "}",
        f"'''",
        "",
        "def in(f, l) {",
        "    def rows = Channel.fromPath(f).splitCsv(header: false)",
        "    if (f in l) {",
        "        rows = Channel.fromList(l[f]).merge(rows)",
        "    }",
        "    return rows.map { row ->",
        "        if (row.size()>1) {",
        "            def (ri, rx) = row",
        "            return tuple(ri, file(rx))",
        "        } else {",
        "            def i = [:]",
        "            return tuple(i, file(row[0]))",
        "        }",
        "    }",
        "}",
        "",
        "",
    ]
    HEADER = "\n".join([
        "params.testSpread=1",
        "params.msm_probe=false",
        "params.msm_run=''",
        f"{_strip_var(context.external_home_var)} = '{context.external_home}'",
        f'{_strip_var(context.external_work_var)} = "{path_map.Render(context.external_work, dialect="groovy")}"',
    ]+bootstrap)
    MAX_FILE_SIZE = int(2**16 * 0.95)

    _archetypes: dict[DataInstance, DataInstance] = {}
    def get_archetype(candidates: list[DataInstance]):
        a = None
        for c in candidates:
            if c not in _archetypes: continue
            a = _archetypes[c]
        if a is None:
            a = candidates[0]
        for c in candidates:
            _archetypes[c] = a
        return a
    def get_io_signature(step: WorkflowStep):
        used_archetypes: list[DataInstance] = []
        for d in step.transform.model.requires:
            insts = step.dependency_map[d]
            archetype = get_archetype(insts)
            used_archetypes.append(archetype)
        produced_archetypes: list[list[DataInstance]] = [
            [get_archetype(insts) for d in dg if (insts := step.ProductsOf(g, d))]
            for g, dg in enumerate(step.transform.model.produces)
        ]
        return used_archetypes, produced_archetypes

    def output_optional(step: WorkflowStep, produced_archetypes, x) -> str:
        # Several product groups: each run fills one, so every output is optional.
        if len(produced_archetypes) > 1: return ", optional: true"
        empty_ok = {
            get_archetype(insts).dtype.key
            for g, dg in enumerate(step.transform.model.produces) for d in dg
            if d in step.transform.may_be_empty and (insts := step.ProductsOf(g, d))
        }
        return ", optional: true" if x.dtype.key in empty_ok else ""

    def prepare_step(step: WorkflowStep):
        process_name = NextflowProcessName(step.order, step.transform.name)
        src = [f"process {process_name}"+" {"]
        src += [
            TAB+f"label 'x{step.transform.GetKey()}x'",
        ] + [
            TAB+f"label 'x{x}x'"
            for x in step.transform.labels
        ]
        def _make_bind_var(i: int, is_assignment=False):
            s = "\\$" if not is_assignment else ""
            return f"{s}b{i+1}"
        raw_external_binds = set()
        for inst in step.uses:
            p = inst.ResolvePath()
            if not p.is_absolute(): continue
            p = path_map.LocalToExternal(p)
            raw_external_binds.add(p.parent)
        external_binds = task._get_common_folders(raw_external_binds)
        AssertBindPathsAreShellSafe(external_binds, str(step.transform.name))
        external_binds_param = ""
        if len(external_binds)>0:
            external_binds_param = Environment(
                image="",
                runtime=context.runtime,
                container=ContainerDef(binds=[
                    (_make_bind_var(i), _make_bind_var(i))
                    for i, _ in enumerate(external_binds)
                ]),
            ).MakeBindsParam()

        res = step.transform.resources
        src_res = []
        if res is not None:
            src_res += [x for x in res.AsNextflowFormat(is_config=True)]
        gpu_req = None
        if res is not None and res.wants_gpu:
            src.append(TAB+f"label 'x{GPU_LABEL}x'")
            gpu_req = {
                "gpus": res.gpus.value,
                "gpu_memory_gb": None if res.gpu_memory is None else res.gpu_memory.value_gb,
            }
            # The preset's xgpux block picks a card from params.gpus by this.
            src_res.append(f"ext.gpuMemoryGB = {gpu_req['gpu_memory_gb'] or 0}")
            src_res.append(f"ext.gpuRequired = {'true' if res.gpus is Gpus.REQUIRED else 'false'}")
        _scan = step.transform._env_scan
        env_requirements[process_name] = {
            "step": step.order,
            "transform": str(step.transform.name),
            "process": process_name,
            "runs": None if _scan is None else len(_scan.runs),
            "envs": _read_env_declarations(step),
            "labels": list(step.transform.labels),
            "gpus": None if gpu_req is None else gpu_req["gpus"],
        }
        duration_is_strict = res is not None and res.duration is not None and res.duration.strict
        memory_is_strict = res is not None and res.memory is not None and res.memory.strict
        if duration_is_strict and memory_is_strict:
            src_res += [
                "errorStrategy = 'ignore'"
            ]
        used_archetypes, produced_archetypes = get_io_signature(step)
        dep_in = {
            d.key: [inst.instance_id for inst in step.dependency_map.get(d, [])]
            for d in step.transform.model.requires
        }
        dep_out = [
            {d.key: [inst.instance_id for inst in step.ProductsOf(g, d)] for d in dep_group}
            for g, dep_group in enumerate(step.transform.model.produces)
        ]
        structure_arity = {
            d.key: len(step.dependency_map.get(d, []))
            for d in itertools.chain(
                step.transform.model.requires,
                [d for g in step.transform.model.produces for d in g],
            )
        }
        slot_channels = {
            d.key: stream(a.dtype)
            for d, a in zip(step.transform.model.requires, used_archetypes)
        }
        sample_arity = len(step.group_by_instances)
        step_meta_file = f"workflow.step_{step.order}.meta"
        cache_decision = cache_decisions.get(step.order)
        with open(context.work_dir / step_meta_file, "w") as f:
            f.write(f"din {json.dumps(dep_in, separators=(',',':'))}\n")
            f.write(f"dot {json.dumps(dep_out, separators=(',',':'))}\n")
            f.write(f"sar {json.dumps(structure_arity, separators=(',',':'))}\n")
            f.write(f"slk {json.dumps(slot_channels, separators=(',',':'))}\n")
            f.write(f"par {sample_arity}\n")
            if gpu_req is not None:
                f.write(f"gpu {json.dumps(gpu_req, separators=(',',':'))}\n")
            if context.rootfs is not None:
                f.write(f"rootfs {context.rootfs.value}\n")
            if cache_decision is not None:
                f.write(f"transform_key {cache_decision['transform_key']}\n")
                f.write(f"signature {cache_decision['signature']}\n")
                f.write(f"step_name {step.transform.name or ''}\n")
                f.write(
                    f"cacheable {'true' if cache_decision['cacheable'] else 'false'}\n"
                )
                f.write(f"session {cache_decision.get('session', 0)}\n")
                slot_files: list[dict] = []
                for branch_idx, dep_group in enumerate(
                    step.transform.model.produces
                ):
                    for dep in dep_group:
                        slot_id = cache_decision[
                            "out_instance_ids"
                        ].get((dep.key, branch_idx), "")
                        insts = step.ProductsOf(branch_idx, dep)
                        if insts:
                            dtype_key = insts[0].dtype.key
                            dtype_name = insts[0].dtype_name
                            ext = (
                                insts[0].dtype.GetPreferredFileExtension()
                                or ""
                            )
                        else:
                            dtype_key = dep.key
                            dtype_name = _dep_type_name(step, dep)
                            ext = dep.GetPreferredFileExtension() or ""
                        slot_files.append({
                            "dtype_key": dtype_key,
                            # The name is what makes a promoted product
                            # describable as a data instance later. The key is
                            # a property-set fingerprint and cannot be turned
                            # back into a type, so it has to travel separately.
                            "dtype_name": dtype_name,
                            "ext": ext,
                            "branch_idx": branch_idx,
                            "slot_id": slot_id,
                        })
                f.write(
                    "slot_files "
                    f"{json.dumps(slot_files, separators=(',',':'))}\n"
                )
        mock_outputs = [
            f'"1-1-{branch+1}.test$hash-{x.dtype.key}{x.dtype.GetPreferredFileExtension()}"'
            for branch, g in enumerate(produced_archetypes) for x in g
        ]

        src += [
            "input:",
            TAB+f'tuple '+','.join(['val(index)']+[f'path({_slot(i)})' for i in range(len(used_archetypes))])
        ] + [
            "output:",
        ] + [
            TAB+f'tuple val(index),path("*-{branch+1}.*-{x.dtype.key}{x.dtype.GetPreferredFileExtension()}"){output_optional(step, produced_archetypes, x)}'
            for branch, g in enumerate(produced_archetypes) for x in g
        ] + [
            "script:",
            '"""',
            f'echo "step {step.order}, sample $index"',
            f'echo "{step.transform.name}"',
            f'echo "res $task.cpus/$task.memory/$task.attempt" >>{METADATA_FILE}',
            f'echo "lin {LIN_ECHO_EXPR}" >>{METADATA_FILE}',
            f'echo "fmt 2" >>{METADATA_FILE}',
            f'cat "${{params.workspace}}/{step_meta_file}" >>{METADATA_FILE}',
            f'echo "inp {",".join(x.dtype.key for x in used_archetypes)}" >>{METADATA_FILE}',
            f'echo "out {";".join(",".join(x.dtype.key for x in g) for g in produced_archetypes)}" >>{METADATA_FILE}',
            f'__msm_wd="\\$(cd "\\$(dirname "\\$0")" && pwd)"',
            f'{_SCRATCH_ONLY} cp -f {METADATA_FILE} "\\$__msm_wd/" || true',
        ] + _copy_inputs_line(step, used_archetypes) + [
            f'{_make_bind_var(i, is_assignment=True)}="{p}"'
            for i, p in enumerate(external_binds)
        ] + [
            f'echo "{external_binds_param}" >{BIND_FILE}',
            f'{context.bootstrap_var}',
            f'bootstrap "{context.external_work_var}" "{step.order}" ${{params.hostName}}',
            # A record lost on the way out of scratch leaves an exit-0 task the
            # trace never sees, so a failed copy fails the task and it retries.
            f'{_SCRATCH_ONLY} [ ! -e {CACHE_RECORD_FILE} ] || cp -f {CACHE_RECORD_FILE} "\\$__msm_wd/" || exit 1',
            f'[ -e .command.success ] && exit 0 || exit 1',
            '"""',
            'stub:',
            'def dt = new Random().nextFloat()*params.testSpread',
            f'def hash = "${{index[0].findAll {{ k, v -> !({_reserved_keys_groovy(the_plan.multi_case)}.contains(k)) }}'
            '.sort().collectEntries { k, v -> [k, v.sort(false)] }}".md5()[0..11]',
            f'"""',
            f'sleep $dt',
            # The stub lane is the only lane the trace tests run in. Without the
            # same metadata the script lane writes, a stub run records no
            # provenance and every shard it promotes is demoted on the next hit.
            f'echo "res 1/1.GB/1" >>{METADATA_FILE}',
            f'echo "lin {LIN_ECHO_EXPR}" >>{METADATA_FILE}',
            f'echo "fmt 2" >>{METADATA_FILE}',
            f'cat "${{params.workspace}}/{step_meta_file}" >>{METADATA_FILE}',
            f'echo "inp {",".join(x.dtype.key for x in used_archetypes)}" >>{METADATA_FILE}',
            f'echo "out {";".join(",".join(x.dtype.key for x in g) for g in produced_archetypes)}" >>{METADATA_FILE}',
            f'touch {" ".join(mock_outputs)}',
            f'"""',
            "}",
            ""
        ]
        return process_name, "\n".join(src), src_res

    def prepare_twin(step: WorkflowStep):
        # A hit runs as a task, on the driver's own host, that links the shard's
        # products into its work dir under the member's position. Nextflow then
        # publishes and traces it like any other task, and no scheduler saw it.
        # No `stub:` block: under `-stub` the copy is still the twin's whole job,
        # and a touched stand-in cannot serve a directory product. `array 0` and
        # `scratch false` override a Slurm preset's catch-all `process` settings, as
        # its `xlocalx` block does: the local executor refuses a job array at compile
        # time, killing the run before any task starts, and a login node's scratch is
        # a tmpfs that turns every link into a copy charged to the user's memory.
        process_name = NextflowProcessName(step.order, step.transform.name)
        twin_name = CachedProcessName(process_name)
        _used, produced_archetypes = get_io_signature(step)
        place = _groovy_literal_text(TwinPlaceBash(context.external_home)) \
            .replace(TWIN_SRC, "${s[1]}").replace(TWIN_DST, "${s[0]}-${s[2]}")
        src = [
            f"process {twin_name}"+" {",
            TAB+"executor 'local'",
            TAB+"array 0",
            TAB+"scratch false",
            TAB+"cache false",
            "input:",
            TAB+"tuple val(index), val(sources)",
            "output:",
        ] + [
            TAB+f'tuple val(index),path("*-{branch+1}.*-{x.dtype.key}{x.dtype.GetPreferredFileExtension()}"){output_optional(step, produced_archetypes, x)}'
            for branch, g in enumerate(produced_archetypes) for x in g
        ] + [
            "script:",
            '"""',
            f'echo "step {step.order} (cached), sample $index"',
            _groovy_literal_text(TwinHomeBash()),
            "${sources.collect { s -> \"" + place + "\" }.join('\\n')}",
            '"""',
            "}",
            "",
        ]
        return twin_name, "\n".join(src), ["cpus = 1", "memory = '256 MB'"]

    def ensure_local_folder(n):
        d = context.work_dir/n
        d.mkdir(exist_ok=True)
        return d
    
    the_plan = task.plan
    def stream(e: Endpoint) -> str:
        return the_plan.streams.get(e.key, e.key)
    def groovy_strings(xs) -> str:
        return "[" + ", ".join("'" + x.replace("\\", "\\\\").replace("'", "\\'") + "'" for x in xs) + "]"

    _given = set(the_plan.given)
    used_given = {x for s in the_plan.steps for x in s.uses if x in _given}
    given_streams = {stream(x.dtype) for x in used_given}

    inputs_dir = ensure_local_folder("inputs")
    s2producer: dict[str, list[WorkflowStep]] = {}
    stream_endpoint: dict[str, Endpoint] = {}
    producer_of: dict[str, int] = {}
    for step in the_plan.steps:
        for pg in step.produces:
            for inst in pg:
                s = stream(inst.dtype)
                stream_endpoint.setdefault(s, inst.dtype)
                s2producer[s] = s2producer.get(s, [])+[step]
                producer_of[inst.instance_id] = step.order
    def source_of(inst: DataInstance):
        return producer_of.get(inst.instance_id, inst.dtype.key)
    final_steps_for_merging: dict[int, set[Endpoint]] = {}
    for s, steps in s2producer.items():
        if s not in given_streams and len(steps)<2: continue
        k = max(x.order for x in steps)
        final_steps_for_merging[k] = final_steps_for_merging.get(k, set())|{stream_endpoint[s]}
    output_copies: dict[str, int] = {}
    to_merge_names: dict[str, list[str]] = {}
    def get_prod_name(x: Endpoint, force_singular=False):
        k = stream(x)
        arity = len(s2producer.get(k, []))+int(k in given_streams)
        if not force_singular and arity>1:
            i = output_copies.get(k, 0)+1
            output_copies[k] = i
            name = f"{k}_{i}"
            _curr = to_merge_names.get(k, [])
            if name not in _curr: _curr.append(name)
            to_merge_names[k] = _curr
        else:
            name = f"{k}"
        return name
    
    unsorted_input_channels: dict[Endpoint, list[DataInstance]] = {}
    _child2parents: dict[Endpoint, set[Endpoint]] = {}
    for inst in the_plan.given:
        e = inst.dtype
        unsorted_input_channels[e] = unsorted_input_channels.get(e, [])+[inst]
        _child2parents[e] = _child2parents.get(e, set())|e.parents # type: ignore
    input_channels: dict[Endpoint, list[DataInstance]] = {}
    while len(_child2parents)>0:
        to_add = []
        for ce, pes in _child2parents.items():
            if len(pes)>0: continue
            to_add.append(ce)
        to_add = sorted(to_add, key=lambda e: unsorted_input_channels[e][0].dtype_name)
        for e in to_add:
            input_channels[e] = unsorted_input_channels[e]
            del _child2parents[e]
        added = set(to_add)
        for e in _child2parents:
            _child2parents[e] = _child2parents[e]-added

    given2order = {}
    for i, x in enumerate(the_plan.given):
        given2order[x] = i
    stream_inputs: dict[str, list[DataInstance]] = {}
    for e, lst in input_channels.items():
        stream_inputs[stream(e)] = stream_inputs.get(stream(e), []) + lst
    prepared_given: list[tuple[Path, str, str]] = []
    _given_by_prod_name: dict[str, list[DataInstance]] = {}
    _path2prod_name = {}
    _path2given_inst: dict[Path, DataInstance] = {}
    for lst in stream_inputs.values():
        inst = get_archetype(lst)
        p = inputs_dir/f"{get_prod_name(inst.dtype, force_singular=True)}"
        v = get_prod_name(inst.dtype)
        k = p, v, "/".join(sorted({i.dtype_name for i in lst}))
        prepared_given.append(k)
        with open(p, "w") as f:
            unique_lst = set(lst)
            if len(unique_lst)==1:
                to_write = [inst]
            else:
                to_write = sorted(lst, key=lambda x: given2order[x])
            _given_by_prod_name[v] = to_write
            for i, x in enumerate(to_write):
                _path = x.ResolvePath()
                _path2prod_name[_path] = v
                _path2given_inst[_path] = x
                f.write(f"{_path}\n")

    SELF_ID_KEY = "__self__"
    _given_lineage = {}
    given_lineage_by_keys = {}
    for prod_name, to_write in _given_by_prod_name.items():
        _parent_indexes: list[dict[str, list[str]]] = []
        _parent_keys: set[str] = set()
        for x in to_write:
            _pi: dict[str, list[str]] = {}
            for pm in x.parent_lib.parents.get(x.path, []):
                _pp = x.parent_lib.Get(pm.path).ResolvePath()
                _parent_inst = _path2given_inst.get(_pp)
                if _parent_inst is None: continue
                _prod_name = _path2prod_name[_pp]
                _pi[_prod_name] = _pi.get(_prod_name, [])+[_parent_inst.instance_id]
                _parent_keys.add(_prod_name)
            _parent_indexes.append(_pi)
        _all_have_parents = all(len(pi) > 0 for pi in _parent_indexes)
        if not _all_have_parents and any(len(pi) > 0 for pi in _parent_indexes):
            _orphans = [
                str(x.path) for x, pi in zip(to_write, _parent_indexes) if len(pi) == 0
            ]
            Log.Warn(
                f"[{prod_name}]: {len(_orphans)} of {len(to_write)} rows declare "
                f"no in-workflow parent, so parent lineage is dropped for ALL of "
                f"them -- anything downstream asking which input one of these "
                f"descends from will get no answer. Unparented: "
                f"{', '.join(_orphans[:5])}{' ...' if len(_orphans) > 5 else ''}"
            )
        _indexes = []
        for x, _pi in zip(to_write, _parent_indexes):
            _row = dict(_pi) if _all_have_parents else {}
            _row[SELF_ID_KEY] = [x.instance_id]
            _indexes.append(_row)
        k = prod_name.split('_')[0]
        _given_lineage[str(inputs_dir.relative_to(context.work_dir)/k)] = _indexes
        if _all_have_parents and _parent_keys:
            given_lineage_by_keys[k] = given_lineage_by_keys.get(k, set())|_parent_keys
    LINEAGE_FILE = "workflow.lineage_of_given.json"
    _lineage_file_data = {
        "lineage": _given_lineage,
        "child2parent": {k: sorted(v) for k, v in given_lineage_by_keys.items()},
    }
    # Kept beside the rows, never in them: a row key reads as a parent stream.
    if the_plan.multi_case:
        _lineage_file_data["cases"] = dict(the_plan.given_cases)
    with open(context.work_dir/LINEAGE_FILE, "w") as f:
        json.dump(_lineage_file_data, f, separators=(',', ':'))

    target_streams = {stream(x.instance.dtype) for x in the_plan.targets}
    readers: dict[str, set[int]] = {}
    src_process = []
    # The workflow body compiles to one JVM method, capped at 64 KB, and a process may
    # be called only from a workflow body, never from a function or closure. A
    # sub-workflow would prefix every process name, and with it each Nextflow task
    # hash. So the body holds only the process calls, each step's wiring is a script
    # function of its own, and the channels pass between them through `o.ch`.
    wf_fns: list[str] = []
    wf_main = []
    def chan(name: str) -> str:
        return f"o.ch._{name}"
    published_channels: dict[str, tuple[int, DataInstance]] = {}
    resources = {}
    env_requirements: dict[str, dict] = {}


    helper_literal = "[" + ", ".join(f"'{t}'" for t in context.cache_helper) + "]"
    cache_root_literal = path_map.Render(context.cache_root, dialect="groovy")
    hits_log_literal = f"{context.external_work_var}/{CACHE_HITS_LOG}"

    pull_orders = {s.order for s in the_plan.steps if s.transform.name == PULL_TRANSFORM}
    pulled_images: dict[str, list[str]] = {}
    # A pull holds back the steps that read its env, so its wiring comes first.
    for step in sorted(the_plan.steps, key=lambda s: s.order not in pull_orders):
        decision = cache_decisions.get(step.order)
        used_archetypes, produced_archetypes = get_io_signature(step)
        produced_names = [get_prod_name(x.dtype) for g in produced_archetypes for x in g]
        produced_snames = [get_prod_name(x.dtype, force_singular=True) for g in produced_archetypes for x in g]
        produced_k = [f"'{x}'" for x in produced_snames]
        produced_k = ", ".join(produced_k)
        k_line = TAB+f"def k = [{produced_k}]"
        fn_out = [k_line]

        _out_ids = (decision or {}).get("out_instance_ids", {})
        produced_slot_ids = [
            _out_ids.get((dep.key, branch_idx), "")
            for branch_idx, dep_group in enumerate(step.transform.model.produces)
            for dep in dep_group if step.ProductsOf(branch_idx, dep)
        ]
        slot_ids_literal = (
            "[" + ", ".join(f"'{s}'" for s in produced_slot_ids) + "]"
        )

        outs_literal = "[" + ", ".join(
            f"[{branch+1}, '-{x.dtype.key}{x.dtype.GetPreferredFileExtension()}']"
            for branch, g in enumerate(produced_archetypes) for x in g
        ) + "]"
        keeps = the_plan.keep_intermediates or any(
            stream(x.dtype) in target_streams for g in produced_archetypes for x in g
        )
        process_name, src, src_res = prepare_step(step)
        if step.order in pull_orders:
            src_res += PULL_RESOURCES
            pulled_images[str(step.order)] = _pulled_images(step)
        # The launch passes -resume, which would replay a step our own cache refuses.
        if not step.transform.cacheable:
            src_res.append("cache = false")
        resources[process_name] = src_res
        src_process.append(src)
        if len(used_archetypes)>0:
            twin_name, twin_src, twin_res = prepare_twin(step)
            resources[twin_name] = twin_res
            src_process.append(twin_src)
            _inst = step.group_by_instances
            _dtypes = {stream(x.dtype) for x in _inst}
            if len(_dtypes)>1:
                _detail = ", ".join(f"{x.dtype_name}({x.dtype.key})" for x in _inst)
                raise ValueError(
                    f"group_by for [{step.transform.name}] bound multiple "
                    f"un-collapsed dtypes {sorted(_dtypes)} -> cannot emit a "
                    f"valid o.group (would NPE at runtime). instances: [{_detail}]"
                )
            _inst = _inst[0]
            gb = stream(_inst.dtype)
            fn_in = [k_line]
            using_symbols = ", ".join(chan(stream(x.dtype)) for x in used_archetypes)
            if the_plan.multi_case and set(step.cases) != set(the_plan.cases):
                cases_var = f"__cases_{step.order}"
                fn_in.append(TAB+f"def {cases_var} = {groovy_strings(step.cases)}")
                using_symbols = ", ".join(
                    f"o.cases({chan(stream(x.dtype))}, {cases_var})" for x in used_archetypes
                )
            # A slot whose served cases read it from different producers is a
            # lane per case: a by-item shared by those cases must not pool them.
            lanes = [
                stream(a.dtype) for d, a in zip(step.transform.model.requires, used_archetypes)
                if the_plan.multi_case and stream(a.dtype) != gb
                and len({source_of(x) for x in step.dependency_map[d]}) > 1
            ]
            lanes_arg = f", {groovy_strings(dict.fromkeys(lanes))}" if lanes else ""
            slk_literal = "[" + ", ".join(f"'{stream(x.dtype)}'" for x in used_archetypes) + "]"
            cacheable = bool(decision and decision.get("cacheable"))
            cache_literal = (
                f"[tk: '{(decision or {}).get('transform_key', '')}', "
                f"sig: '{(decision or {}).get('signature', '')}', "
                f"slk: {slk_literal}, "
                f"cache_root: \"{cache_root_literal}\", "
                f"cacheable: {'true' if cacheable else 'false'}, "
                f"helper: {helper_literal}, "
                f"hits_log: \"{hits_log_literal}\", "
                f"outs: {outs_literal}, "
                f"keep: {'true' if keeps else 'false'}, "
                f"step: {step.order}, step_name: '{step.transform.name}']"
            )
            miss_var = f"__miss_{step.order}"
            hit_var = f"__hit_{step.order}"
            synth_var = f"__synth_{step.order}"
            out_var = f"__out_{step.order}"
            fn_in += [
                TAB+f"def ({miss_var}, {hit_var}, {synth_var}) = o.group('{gb}', [{using_symbols}], k, "
                f"{step.transform.batch_size}, {cache_literal}{lanes_arg})",
                TAB+f"o.ch.{hit_var} = {hit_var}",
                TAB+f"o.ch.{synth_var} = {synth_var}",
                TAB+f"return {miss_var}",
            ]
            fn_out.append(
                TAB+f"def {out_var} = o.mixOuts(o.asStreams(miss), o.asStreams(hit), o.ch.{synth_var})"
            )
            wf_fns += [f"def msm_in_{step.order}(o) {{"] + fn_in + ["}"]
            out_params = "o, miss, hit"
            call = (
                f"msm_out_{step.order}(o, {process_name}(msm_in_{step.order}(o)), "
                f"{twin_name}(o.ch.{hit_var}))"
            )
            if step.order in pull_orders:
                skipped = "; ".join(f"{chan(x)} = o.skipped('{x}')" for x in produced_names)
                call = f"if (o.pulling({step.order})) {{ {call} }} else {{ {skipped} }}"
            wf_main.append(call)
            post_args = slot_ids_literal
            for x in used_archetypes:
                readers.setdefault(stream(x.dtype), set()).add(step.order)
        else:
            out_var = f"__out_{step.order}"
            fn_out.append(
                TAB+f"def {out_var} = o.isProbing() ? o.unknowns({step.order}, {outs_literal}) : o.asStreams(ran)"
            )
            out_params = "o, ran"
            wf_main.append(
                f"if (o.isProbing()) {{ msm_out_{step.order}(o, null) }}"
                f" else {{ msm_out_{step.order}(o, {process_name}()) }}"
            )
            post_args = slot_ids_literal
            if the_plan.multi_case and set(step.cases) != set(the_plan.cases):
                post_args += f", {groovy_strings(step.cases)}"
        if len(produced_names) == 1:
            fn_out.append(
                TAB+f"{chan(produced_names[0])} = (o.post({out_var}, k, {post_args}))[0]"
            )
        else:
            fn_out.append(TAB+f"def __posted = o.post({out_var}, k, {post_args})")
            fn_out += [
                TAB+f"{chan(x)} = __posted[{i}]" for i, x in enumerate(produced_names)
            ]
        if step.order in pull_orders:
            for x in used_archetypes:
                fn_out.append(TAB+f"{chan(stream(x.dtype))} = o.after({chan(stream(x.dtype))}, {chan(produced_names[0])})")
        if step.order in final_steps_for_merging:
            for e in final_steps_for_merging[step.order]:
                names = to_merge_names[stream(e)]
                to_mix = [chan(x) for x in names]
                name = get_prod_name(e, force_singular=True)
                fn_out.append(
                    TAB+f"{chan(name)} = o.mix([{', '.join(to_mix)}])"
                )
        wf_fns += [f"def msm_out_{step.order}({out_params}) {{"] + fn_out + ["}", ""]

        if the_plan.keep_intermediates:
            to_pubish = [x for g in produced_archetypes for x in g]
        else:
            to_pubish = [x for g in produced_archetypes for x in g if stream(x.dtype) in target_streams]
        for inst in to_pubish:
            published_channels[stream(inst.dtype)] = (step.order, inst)

    with open(context.work_dir/context.resources_file, "w") as f:
        _src = [
            "process {"
        ]
        for name, lines in resources.items():
            _src += [
                TAB+f"withName: '{name}' "+"{"
            ] + [
                TAB+TAB+l for l in lines
            ] + [
                TAB+"}"
            ]
        _src.append("}")
        for line in _src:
            f.write(line+"\n")

    with open(context.work_dir/AgentPaths.ENV_MANIFEST, "w") as f:
        json.dump(
            {
                "schema": AgentPaths.ENV_MANIFEST_SCHEMA,
                # The per-task rootfs override, recorded beside the images
                # because whoever materialises them ahead of a run has to
                # produce the artifact the steps will actually look for. It is
                # otherwise reachable only from per-step meta, which the
                # launching host would have to parse a step at a time. `null`
                # means none was declared, so the agent's own tendency stands.
                "rootfs": None if context.rootfs is None else context.rootfs.value,
                "steps": env_requirements,
            } | ({"pulls": pulled_images} if pulled_images else {}),
            f, separators=(",", ":"),
        )
        f.write("\n")

    published_slots = sorted(
        cache_decisions[step.order]["out_instance_ids"].get((dep.key, g), "")
        for step in the_plan.steps if step.order in cache_decisions
        for g, dep_group in enumerate(step.transform.model.produces) for dep in dep_group
        if any(stream(i.dtype) in published_channels for i in step.ProductsOf(g, dep))
    )
    with open(context.work_dir/FOOTPRINT_FILE, "w") as f:
        json.dump({
            "published": published_slots,
            "keep": sorted(published_channels),
            "readers": {k: sorted(v) for k, v in sorted(readers.items())},
        }, f)

    footprint_literal = (
        f"[probe: params.msm_probe, delete: {'false' if the_plan.keep_intermediates else 'true'}, "
        f"keep: _fp.keep, readers: _fp.readers, "
        f"cache_root: \"{cache_root_literal}\", run: params.msm_run, helper: {helper_literal}, "
        f"skip: \"{context.external_work_var}/{SKIP_FILE}\", "
        f"probe_log: \"{context.external_work_var}/{PROBE_LOG}\", "
        f"deleted_log: \"{context.external_work_var}/{DELETED_LOG}\"]"
    )

    wf_output = []
    _s2target = {stream(x.instance.dtype):x for x in the_plan.targets}
    publish_filter: dict[str, list[str]] = {}
    if the_plan.multi_case and not the_plan.keep_intermediates:
        for ch in published_channels:
            wanted = {x.case for x in the_plan.targets if stream(x.instance.dtype) == ch}
            if wanted != set(the_plan.cases):
                publish_filter[ch] = [c for c in the_plan.cases if c in wanted]
    def given_served(prod_name: str) -> str:
        if not the_plan.multi_case:
            return ""
        served = {c for x in _given_by_prod_name[prod_name] for c in the_plan.given_cases.get(x.instance_id, the_plan.cases)}
        return f", {groovy_strings([c for c in the_plan.cases if c in served])}"

    # The run summary lists each output under its entry name, so name it for the folder.
    entry_names: dict[str, str] = {}
    def entry_name(ch: str, out_name: str) -> str:
        ident = re.sub(r"\W+", "_", out_name).strip("_")
        if not ident or ident[0].isdigit() or ident in entry_names.values():
            ident = f"_{ch}"
        entry_names[ch] = ident
        return ident

    sample_free = task.SampleFreeOrders()
    for ch, (step_order, inst) in published_channels.items():
        spec_name = inst.dtype_name.replace(' ', '_').replace("::", "-")
        if ch in _s2target:
            out_name = _s2target[ch].name.replace(' ', '_').replace("::", "-")
        else:
            out_name = f"{step_order}_{spec_name}"
        if step_order in sample_free:
            out_name = f"{'envs' if step_order in pull_orders else AgentPaths.RESULTS_REFERENCES}/{out_name}"
        wf_output += [
            TAB+entry_name(ch, out_name)+" {",
            TAB+TAB+f"path '{out_name}'",
            TAB+"}",
        ]

    setup_fn = [
        "def msm_setup(o) {",
        TAB+f'def _fp = new groovy.json.JsonSlurper().parseText(file("{FOOTPRINT_FILE}").text)',
        TAB+f'o.footprint({footprint_literal})',
        TAB+f'def _lf = new groovy.json.JsonSlurper().parseText(file("{LINEAGE_FILE}").text)',
        TAB+'o.seedParents(_lf.child2parent)',
    ] + (
        [TAB+f'o.pulls(file("{PULLS_FILE}"))'] if pull_orders else []
    ) + (
        [TAB+'o.seedCases(_lf.cases)'] if the_plan.multi_case else []
    ) + [
        TAB+'return _lf.lineage',
        "}",
        "",
    ]
    given_lines = [
        TAB+f'{chan(v)} = (o.postIn([in("{p.relative_to(context.work_dir)}", l)], ["{p.name}"]{given_served(v)}))[0] // {n}'
        for p, v, n in prepared_given
    ]
    given_chunks = [given_lines[i:i+GIVEN_PER_FN] for i in range(0, len(given_lines), GIVEN_PER_FN)]
    for i, chunk in enumerate(given_chunks):
        setup_fn += [f"def msm_given_{i+1}(o, l) {{"] + chunk + ["}", ""]

    content = setup_fn + wf_fns + [
        f"workflow"+" {",
        "main:",
        f'o = new Orchestrator(Channel.fromList([null])) // cant create channels in groovy',
        'l = msm_setup(o)',
    ] + [
        f"msm_given_{i+1}(o, l)" for i in range(len(given_chunks))
    ] + [
        line for line in wf_main
    ] + [
        "o.seal()",
        "",
        "publish:",
    ] + [
        f"{entry_names[k]} = o.publish({chan(k)}, {groovy_strings(publish_filter[k])})"
        if k in publish_filter else f"{entry_names[k]} = o.publish({chan(k)})"
        for k in published_channels
    ] + [
        "}",
        "",
        "output {",
    ] + [
        line for line in wf_output
    ] + [
        "}",
    ]

    with open(context.work_dir/context.workflow_file, "w") as f:
        f.write("\n".join([HEADER]+src_process+content))
