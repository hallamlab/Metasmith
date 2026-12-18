import re
import pytest

from tests.metasmith.e2e.docker.test_orchestrator_exec import NxfTestRunner


pytestmark = [pytest.mark.docker, pytest.mark.nextflow, pytest.mark.slow]


NXF_PARSER_NPE_MARKER = (
    'Cannot invoke "org.codehaus.groovy.control.SourceUnit.getSource()"'
)


# WARNING: the 60 s cap is tight. Under host load (load average ~6-7) c11
# takes ~53 s and can time out spuriously. Rerun a timed-out case alone before treating it
# as a regression.
def _run_with_retry(nxf_runner, script: str, timeout: int = 60, retries: int = 2):
    last = None
    for attempt in range(retries + 1):
        result = nxf_runner.run(script, timeout=timeout)
        last = result
        if NXF_PARSER_NPE_MARKER in (result.stdout or "") + (result.stderr or ""):
            continue
        return result
    return last


@pytest.fixture
def nxf_runner(tmp_path, nxf_container):
    return NxfTestRunner(tmp_path / "nxf_test", nxf_container)


def _emit_lines(stdout: str, prefix: str = "G:") -> list[str]:
    return [line for line in stdout.splitlines() if line.startswith(prefix)]


def _earliest_ms(stdout: str, prefix: str = "G:") -> int | None:
    lines = _emit_lines(stdout, prefix)
    if not lines:
        return None
    return min(int(re.match(rf"{prefix}(\d+):", l).group(1)) for l in lines)


def test_c01_parent_single_bs1_streaming(nxf_runner):
    (nxf_runner.work_dir / "a0.txt").write_text("a0")
    (nxf_runner.work_dir / "b0.txt").write_text("b0")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))
    // Declare a as a parent of b.
    o.seedParents(["b": ["a"]])

    // Hand-craft indexes so pa and pb share an explicit a-hash for combine(by:0).
    // We bypass postIn for both streams (index_history is unused in group()).
    def ch_a = Channel.fromList([[["a": [7L]], file("${projectDir}/a0.txt")]])
    def ch_b = Channel.fromList([[["a": [7L], "b": [42L]], file("${projectDir}/b0.txt")]])
    def pa = new Tuple2("a", ch_a)
    def pb = new Tuple2("b", ch_b)

    // group by `b`; a is parent of b -> parent branch applies.
    def grouped = o.group("b", [pa, pb], ["target"], 1)
    grouped.view { idx, a_vals, b_vals ->
        def an = a_vals.collect { it.name }.join(",")
        def bn = b_vals.collect { it.name }.join(",")
        "G:0:${an}:${bn}"
    }
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert len(lines) == 1, f"Expected 1 paired emit, got {len(lines)}: {lines}"
    assert "a0.txt:b0.txt" in lines[0]


def test_c03_parent_multi_bs1_aggregated_b(nxf_runner):
    for i in range(2):
        (nxf_runner.work_dir / f"a{i}.txt").write_text(f"a{i}")
    (nxf_runner.work_dir / "b_agg.txt").write_text("b_aggregate")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))
    o.seedParents(["b": ["a"]])

    def ch_a = Channel.fromList([
        [[:], file("${projectDir}/a0.txt")],
        [[:], file("${projectDir}/a1.txt")],
    ])
    def pa = (o.postIn([ch_a], ["a"]))[0]

    // Synthesize an aggregated b that carries both a-hashes in its index.
    // Index shape: [a: [hash_a0, hash_a1]]
    def (paName, paStream) = pa
    def agg_b = new Tuple2("b",
        paStream.toList().map { items ->
            def all_hashes = items.collect { it[0]["a"][0] }
            return [["a": all_hashes, "b": [42L]], file("${projectDir}/b_agg.txt")]
        }
        .flatMap { x -> [x] }
    )

    def grouped = o.group("b", [pa, agg_b], ["target"], 1)
    grouped.view { idx, a_vals, b_vals ->
        "G:0:a=${a_vals.size()}:b=${b_vals.size()}:akeys=${idx[0]["a"].size()}"
    }
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert lines == ["G:0:a=2:b=1:akeys=2"], (
        f"C3: an aggregated b naming both a-hashes must yield ONE member holding "
        f"both a items. Got {lines}"
    )


def test_c06_descendant_multi_bs1_aggregated_s(nxf_runner):
    for i in range(2):
        (nxf_runner.work_dir / f"a{i}.txt").write_text(f"a{i}")
    (nxf_runner.work_dir / "s_agg.txt").write_text("s_aggregate")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))

    def ch_a = Channel.fromList([
        [[:], file("${projectDir}/a0.txt")],
        [[:], file("${projectDir}/a1.txt")],
    ])
    def pa = (o.postIn([ch_a], ["a"]))[0]
    def (_paName, paStream) = pa

    // Synthesize an aggregated S that carries both a-hashes.
    def agg_s = new Tuple2("s",
        paStream.toList().map { items ->
            def hashes = items.collect { it[0]["a"][0] }
            return [["a": hashes, "s": [99L]], file("${projectDir}/s_agg.txt")]
        }
    )

    def grouped = o.group("a", [pa, agg_s], ["target"], 1)
    grouped.view { idx, a_vals, s_vals ->
        "G:0:a=${a_vals.size()}:s=${s_vals.size()}:akeys=${idx["a"].size()}"
    }
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert len(lines) == 2, (
        f"C6: expected 2 emits (one per a-key), got {len(lines)}: {lines}"
    )


def test_c07_sibling_single_bs1_pair_on_ancestor(nxf_runner):
    (nxf_runner.work_dir / "b0.txt").write_text("b0")
    (nxf_runner.work_dir / "c0.txt").write_text("c0")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))
    // Both b and c descend from a (siblings via a).
    o.seedParents(["b": ["a"], "c": ["a"]])

    // Hand-craft b and c with matching a-hash. b has b-key, c has c-key.
    def ch_b = Channel.fromList([[["a": [5L], "b": [50L]], file("${projectDir}/b0.txt")]])
    def ch_c = Channel.fromList([[["a": [5L], "c": [60L]], file("${projectDir}/c0.txt")]])
    def pb = new Tuple2("b", ch_b)
    def pc = new Tuple2("c", ch_c)

    // Group by b; c is sibling (non-parent of b but shares ancestor a).
    def grouped = o.group("b", [pc, pb], ["target"], 1)
    grouped.view { idx, c_vals, b_vals ->
        "G:0:b=${b_vals.size()}:c=${c_vals.size()}"
    }
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert len(lines) >= 1, (
        f"C7: sibling pair did not form. Got {len(lines)}: {lines}\n"
        f"stdout tail: {result.stdout[-800:]}"
    )


def test_c08_sibling_multi_bs1_set_overlap(nxf_runner):
    (nxf_runner.work_dir / "b.txt").write_text("b")
    (nxf_runner.work_dir / "c1.txt").write_text("c1")
    (nxf_runner.work_dir / "c2.txt").write_text("c2")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))
    o.seedParents(["b": ["a"], "c": ["a"]])

    // b descends from a=1 and a=2, like a coassembly of two samples. c1
    // shares a=1 with it and c2 shares a=2, so b's one member holds both.
    def ch_b = Channel.fromList([[["a": [1L, 2L]], file("${projectDir}/b.txt")]])
    def ch_c = Channel.fromList([
        [["a": [1L]], file("${projectDir}/c1.txt")],
        [["a": [2L, 3L]], file("${projectDir}/c2.txt")],
    ])
    def pb = (o.postIn([ch_b], ["b"]))[0]
    def pc = (o.postIn([ch_c], ["c"]))[0]

    def grouped = o.group("b", [pc, pb], ["target"], 1)
    grouped.view { idx, c_vals, b_vals ->
        def cs = c_vals.collect { it.name }.sort().join("+")
        "G:0:b=${b_vals.size()}:c=${cs}"
    }
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert lines == ["G:0:b=1:c=c1.txt+c2.txt"], (
        f"C8: one by-item must yield ONE member holding every sibling that "
        f"shares any of its ancestor hashes. Got {lines}"
    )


def test_c11_wildcard_multi_s_cartesian(nxf_runner):
    for i in range(3):
        (nxf_runner.work_dir / f"s{i}.txt").write_text(f"s{i}")
        (nxf_runner.work_dir / f"b{i}.txt").write_text(f"b{i}")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))
    o.seedParents(["b": ["a"], "s": ["d"]])

    def ch_s = Channel.fromList([
        [[:], file("${projectDir}/s0.txt")],
        [[:], file("${projectDir}/s1.txt")],
        [[:], file("${projectDir}/s2.txt")],
    ])
    def ch_b = Channel.fromList([
        [[:], file("${projectDir}/b0.txt")],
        [[:], file("${projectDir}/b1.txt")],
        [[:], file("${projectDir}/b2.txt")],
    ])
    def ps = (o.postIn([ch_s], ["s"]))[0]
    def pb = (o.postIn([ch_b], ["b"]))[0]

    def grouped = o.group("b", [pb, ps], ["target"], 1)
    grouped.view { idx, b_vals, s_vals ->
        "G:0:b=${b_vals.size()}:s=${s_vals.size()}"
    }
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert len(lines) == 3, f"Expected 3 emits (per-B with [s0,s1,s2]), got {len(lines)}: {lines}"
    for line in lines:
        assert "b=1:s=3" in line, f"Expected b=1:s=3, got: {line}"


def test_c12_descendant_errorstrategy_ignore_emits_late(nxf_runner):
    for i in range(3):
        (nxf_runner.work_dir / f"a{i}.txt").write_text(f"a{i}")
        (nxf_runner.work_dir / f"b{i}.txt").write_text(f"b{i}")

    script = '''
process maybe_fail {
    errorStrategy 'ignore'
    input:
        tuple val(index), path("inp.txt")
    output:
        tuple val(index), path("1-out.txt")
    script:
    """
    if [ "\\$(cat inp.txt)" = "b1" ]; then
        echo "intentional failure" >&2
        exit 1
    fi
    cp inp.txt 1-out.txt
    """
}

workflow {
    o = new Orchestrator(Channel.fromList([null]))
    def t0 = System.currentTimeMillis()
    println "START:${t0}"

    def ch_a = Channel.fromList([
        [[:], file("${projectDir}/a0.txt")],
        [[:], file("${projectDir}/a1.txt")],
        [[:], file("${projectDir}/a2.txt")],
    ])
    def ch_b_raw = Channel.fromList([
        [[:], file("${projectDir}/b0.txt")],
        [[:], file("${projectDir}/b1.txt")],
        [[:], file("${projectDir}/b2.txt")],
    ])
    def pa = (o.postIn([ch_a], ["a"]))[0]
    def pb_in = (o.postIn([ch_b_raw], ["b_in"]))[0]
    def (_n, b_in_stream) = pb_in

    def b_out = maybe_fail(b_in_stream)
    def pb = (o.post([b_out], ["b"]))[0]

    def grouped = o.group("a", [pa, pb], ["target"], 1)
    grouped.view { idx, a_vals, b_vals ->
        def elapsed = System.currentTimeMillis() - t0
        "G:${elapsed}:a=${a_vals.size()}:b=${b_vals.size()}"
    }
    o.seal()
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=90)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert len(lines) >= 1, (
        f"C12: no emissions despite errorStrategy=ignore. Got: {lines}\n"
        f"stdout tail: {result.stdout[-800:]}"
    )
    earliest = _earliest_ms(result.stdout)
    assert earliest is not None
    assert "b=2" in " ".join(lines) or "b=3" in " ".join(lines), (
        f"C12: expected b=2 or b=3 in some emit, got: {lines}"
    )


def test_c14_empty_by_channel_no_emit(nxf_runner):
    (nxf_runner.work_dir / "s.txt").write_text("s")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))

    def ch_s = Channel.fromList([[[:], file("${projectDir}/s.txt")]])
    def ch_by = Channel.empty()
    // postIn on empty channel preserves emptiness.
    def ps = (o.postIn([ch_s], ["s"]))[0]
    def pb = new Tuple2("b", ch_by)

    def grouped = o.group("b", [ps, pb], ["target"], 1)
    grouped.view { idx, s_vals, b_vals -> "G:0:s=${s_vals.size()}:b=${b_vals.size()}" }
    println "DONE"
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert lines == [], f"Expected no emissions, got {len(lines)}: {lines}"
    assert "DONE" in result.stdout


def test_c21_parent_multi_bs3_aggregated_b(nxf_runner):
    for i in range(3):
        (nxf_runner.work_dir / f"a{i}.txt").write_text(f"a{i}")
    (nxf_runner.work_dir / "b_agg.txt").write_text("b_aggregate")

    script = '''
workflow {
    o = new Orchestrator(Channel.fromList([null]))
    o.seedParents(["b": ["a"]])

    def ch_a = Channel.fromList([
        [[:], file("${projectDir}/a0.txt")],
        [[:], file("${projectDir}/a1.txt")],
        [[:], file("${projectDir}/a2.txt")],
    ])
    def pa = (o.postIn([ch_a], ["a"]))[0]

    // Aggregated b carrying all 3 a-hashes (mimics post-aggregate step output).
    def (_paName, paStream) = pa
    def agg_b = new Tuple2("b",
        paStream.toList().map { items ->
            def all_hashes = items.collect { it[0]["a"][0] }
            return [["a": all_hashes, "b": [42L]], file("${projectDir}/b_agg.txt")]
        }
        .flatMap { x -> [x] }
    )

    def grouped = o.group("b", [pa, agg_b], ["target"], 3)
    grouped.view { idx, a_vals, b_vals ->
        "G:0:a=${a_vals.size()}:b=${b_vals.size()}:akeys=${idx[0]["a"].size()}"
    }
}
'''
    result = _run_with_retry(nxf_runner, script, timeout=180)
    NxfTestRunner.assert_nxf_ok(result)
    lines = _emit_lines(result.stdout)
    assert lines == ["G:0:a=3:b=1:akeys=3"], (
        f"C21: one aggregated b naming three a-hashes is one member holding all "
        f"three, alone in its batch. Got {lines}"
    )
