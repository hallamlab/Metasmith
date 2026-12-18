from pathlib import Path


from metasmith.caching.keys import BLAKE3_DIGEST_LEN
from metasmith.models.libraries import DataInstanceLibrary, DataTypeLibrary
from metasmith.models.solver import Endpoint


def test_data_instance_id_is_stable_across_lineage_retyping(tmp_path):
    lib = DataInstanceLibrary(tmp_path / "samples.xgdb")
    types = DataTypeLibrary()
    types["assembly"] = Endpoint(properties={"assembly"})
    lib.AddTypeLibrary(namespace="mock", lib=types)
    (lib.location / "assembly.fa").write_text(">c1\nACGT\n")
    lib.AddItem(path=Path("assembly.fa"), dtype="mock::assembly")

    inst = lib.Get(Path("assembly.fa"))
    lineage_ep = Endpoint(properties=inst.dtype.properties, parents={inst.dtype})
    remapped = inst.WithDType(lineage_ep)

    assert remapped.instance_id == inst.instance_id
    assert remapped.legacy_key != inst.legacy_key
    assert remapped.dtype.key != inst.dtype.key


def test_data_instance_pack_unpack_preserves_instance_id(tmp_path):
    lib = DataInstanceLibrary(tmp_path / "samples_pack.xgdb")
    types = DataTypeLibrary()
    types["assembly"] = Endpoint(properties={"assembly"})
    lib.AddTypeLibrary(namespace="mock", lib=types)
    (lib.location / "assembly.fa").write_text(">c1\nACGT\n")
    lib.AddItem(path=Path("assembly.fa"), dtype="mock::assembly")

    inst = lib.Get(Path("assembly.fa"))
    packed = inst.Pack()
    unpacked = inst.Unpack(packed, {lib.GetKey(): lib})

    assert unpacked.instance_id == inst.instance_id
    assert unpacked._key == inst.instance_id
    assert unpacked.Pack()["instance_id"] == packed["instance_id"] == inst.instance_id
    assert len(bytes.fromhex(inst.instance_id)) == 2 + BLAKE3_DIGEST_LEN


def test_g3_manifest_id_matches_trace_file_instance_id(tmp_path, virtual_runtime):
    from tests.metasmith.flow.conftest import build_linear_plan, run_and_load

    bp = build_linear_plan(tmp_path, n_steps=2)
    _task, lib = run_and_load(virtual_runtime, bp)

    events = lib.find_invocations()
    assert events, "expected >=1 invocation after 2-step plan"

    trace_id_to_relpath: dict[str, str] = {}
    for ev in events:
        for pf in ev.produces:
            if not pf.path or not pf.file_instance_id:
                continue
            trace_id_to_relpath[pf.file_instance_id] = pf.path
    assert trace_id_to_relpath, "trace events carry no file_instance_id entries"

    promoted_matches = 0
    leaf_origins = []
    for path, meta in lib.instance_meta.items():
        if meta.get("origin") != "lineage":
            leaf_origins.append((str(path), meta.get("origin"), meta.get("instance_id")))
            continue
        mid = meta["instance_id"]
        assert mid in trace_id_to_relpath, (
            f"manifest entry [{path}] has origin=lineage with "
            f"instance_id={mid!r} but no trace event carries that id; "
            f"available trace ids: {sorted(trace_id_to_relpath)[:5]}"
        )
        promoted_matches += 1
    assert promoted_matches >= 1, (
        f"no promoted-origin manifest entries observed; all leaf: "
        f"{leaf_origins!r}"
    )

    promoted_id = next(
        meta["instance_id"]
        for meta in lib.instance_meta.values()
        if meta.get("origin") == "lineage"
    )
    visited = [getattr(n, "instance_id", None) for n in lib.walk_ancestors(promoted_id)]
    visited = [v for v in visited if v]
    assert visited, (
        f"walk_ancestors({promoted_id!r}) returned empty — G3 bridge is broken"
    )
    assert len(visited) == len(set(visited)), (
        f"walk_ancestors yielded duplicate ancestors: {visited!r}"
    )
    assert promoted_id not in visited, (
        f"walk_ancestors yielded the query target itself: {promoted_id!r}"
    )
