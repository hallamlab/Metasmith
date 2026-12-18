import pytest
import tempfile
import shutil
from pathlib import Path

from metasmith.models.libraries import DataInstanceLibrary, DataTypeLibrary
from metasmith.models.solver import Endpoint


class TestDataInstanceLibrarySaveLoad:
    @pytest.fixture
    def temp_dir(self):
        d = tempfile.mkdtemp()
        yield Path(d)
        shutil.rmtree(d)

    @pytest.fixture
    def binning_types(self, temp_dir) -> DataTypeLibrary:
        types = DataTypeLibrary()
        types["read_metadata"] = Endpoint(properties={"read_metadata"})
        types["reads"] = Endpoint(properties={"reads"})
        types["read_qc_stats"] = Endpoint(properties={"read_qc_stats"})
        types["assembly"] = Endpoint(properties={"assembly"})
        types["bam"] = Endpoint(properties={"bam"})

        types_path = temp_dir / "binning_types.yml"
        types.Save(types_path)
        return types_path

    def test_save_load_multiple_samples_preserve_lineage(self, temp_dir, binning_types):
        lib_path = temp_dir / "lib"
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(binning_types, namespace="binning")

        meta_a = lib.AddItem(Path("sampleA/metadata.json"), "binning::read_metadata")
        reads_a = lib.AddItem(Path("sampleA/reads.fastq"), "binning::reads", parents=[meta_a])
        stats_a = lib.AddItem(Path("sampleA/stats.json"), "binning::read_qc_stats", parents=[reads_a])
        asm_a = lib.AddItem(Path("sampleA/assembly.fasta"), "binning::assembly", parents=[reads_a])

        meta_b = lib.AddItem(Path("sampleB/metadata.json"), "binning::read_metadata")
        reads_b = lib.AddItem(Path("sampleB/reads.fastq"), "binning::reads", parents=[meta_b])
        stats_b = lib.AddItem(Path("sampleB/stats.json"), "binning::read_qc_stats", parents=[reads_b])
        asm_b = lib.AddItem(Path("sampleB/assembly.fasta"), "binning::assembly", parents=[reads_b])

        for sample in ["sampleA", "sampleB"]:
            (lib_path / sample).mkdir(parents=True)
            (lib_path / sample / "metadata.json").write_text("{}")
            (lib_path / sample / "reads.fastq").write_text("")
            (lib_path / sample / "stats.json").write_text("{}")
            (lib_path / sample / "assembly.fasta").write_text("")

        lib.Save()

        loaded = DataInstanceLibrary.Load(lib_path)

        assert stats_a in loaded.parents
        stats_a_ancestors = {p.path for p in loaded.parents[stats_a]}
        assert reads_a in stats_a_ancestors, "stats_a should have reads_a as ancestor"
        assert meta_a in stats_a_ancestors, "stats_a should have meta_a as grandparent ancestor"

        assert reads_a in loaded.parents
        assert {p.path for p in loaded.parents[reads_a]} == {meta_a}

        assert stats_b in loaded.parents
        stats_b_ancestors = {p.path for p in loaded.parents[stats_b]}
        assert reads_b in stats_b_ancestors, "stats_b should have reads_b as ancestor"
        assert meta_b in stats_b_ancestors, "stats_b should have meta_b as grandparent ancestor"

        assert reads_b in loaded.parents
        assert {p.path for p in loaded.parents[reads_b]} == {meta_b}

        assert reads_b not in stats_a_ancestors, "stats_a should not have reads_b"
        assert meta_b not in stats_a_ancestors, "stats_a should not have meta_b"

        assert reads_a not in stats_b_ancestors, "stats_b should not have reads_a"
        assert meta_a not in stats_b_ancestors, "stats_b should not have meta_a"

    def test_save_load_pack_unpack_equivalence(self, temp_dir, binning_types):
        lib_path = temp_dir / "lib"
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(binning_types, namespace="binning")

        meta_path = lib.AddItem(Path("sample1/metadata.json"), "binning::read_metadata")
        reads_path = lib.AddItem(Path("sample1/reads.fastq"), "binning::reads", parents=[meta_path])
        stats_path = lib.AddItem(Path("sample1/stats.json"), "binning::read_qc_stats", parents=[reads_path])
        asm_path = lib.AddItem(Path("sample1/assembly.fasta"), "binning::assembly", parents=[reads_path])

        (lib_path / "sample1").mkdir(parents=True)
        (lib_path / "sample1/metadata.json").write_text("{}")
        (lib_path / "sample1/reads.fastq").write_text("")
        (lib_path / "sample1/stats.json").write_text("{}")
        (lib_path / "sample1/assembly.fasta").write_text("")

        packed_before = lib.Pack()

        lib.Save()

        loaded = DataInstanceLibrary.Load(lib_path)
        packed_after = loaded.Pack()

        assert packed_before["manifest"] == packed_after["manifest"], \
            f"Manifest mismatch:\nBefore: {packed_before['manifest']}\nAfter: {packed_after['manifest']}"


class TestDataInstanceLibraryTrace:
    @pytest.fixture
    def temp_dir(self):
        d = tempfile.mkdtemp()
        yield Path(d)
        shutil.rmtree(d)

    @pytest.fixture
    def mock_types(self, temp_dir) -> Path:
        types = DataTypeLibrary()
        types["metadata"] = Endpoint(properties={"metadata"})
        types["reads"] = Endpoint(properties={"reads"})
        types["assembly"] = Endpoint(properties={"assembly"})
        types["qc_stats"] = Endpoint(properties={"qc_stats"})
        types["bam"] = Endpoint(properties={"bam"})
        types_path = temp_dir / "mock_types.yml"
        types.Save(types_path)
        return types_path

    def _make_lib(self, temp_dir, mock_types, name="lib"):
        lib_path = temp_dir / name
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(mock_types, namespace="mock")
        return lib, lib_path

    def _make_file(self, lib_path, rel_path):
        p = lib_path / rel_path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("")


    def test_trace_no_relationship(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "meta.json")
        self._make_file(lib_path, "asm.fa")
        lib.AddItem(Path("meta.json"), "mock::metadata")
        lib.AddItem(Path("asm.fa"), "mock::assembly")

        results = list(lib.Trace("mock::assembly", "mock::metadata"))
        assert len(results) == 0

    def test_trace_same_type(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "meta1.json")
        self._make_file(lib_path, "meta2.json")
        lib.AddItem(Path("meta1.json"), "mock::metadata")
        lib.AddItem(Path("meta2.json"), "mock::metadata")

        results = list(lib.Trace("mock::metadata", "mock::metadata"))
        assert len(results) == 0


    def test_trace_diamond_dependency(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        for f in ["meta.json", "reads.fq", "asm.fa", "qc.json", "out.bam"]:
            self._make_file(lib_path, f"s1/{f}")
        m = lib.AddItem(Path("s1/meta.json"), "mock::metadata")
        r = lib.AddItem(Path("s1/reads.fq"), "mock::reads", parents=[m])
        a = lib.AddItem(Path("s1/asm.fa"), "mock::assembly", parents=[r])
        q = lib.AddItem(Path("s1/qc.json"), "mock::qc_stats", parents=[r])
        b = lib.AddItem(Path("s1/out.bam"), "mock::bam", parents=[a, r])

        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        results = list(loaded.Trace("mock::bam", "mock::metadata"))
        assert len(results) == 1

        results = list(loaded.Trace("mock::bam", "mock::reads"))
        assert len(results) == 1

        results = list(loaded.Trace("mock::bam", "mock::assembly"))
        assert len(results) == 1

        results = list(loaded.Trace("mock::bam", "mock::qc_stats"))
        assert len(results) == 0

    def test_trace_many_samples_after_save_load(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        sample_map = {}
        for i in range(8):
            for f in ["meta.json", "reads.fq", "asm.fa", "out.bam"]:
                self._make_file(lib_path, f"s{i}/{f}")
            m = lib.AddItem(Path(f"s{i}/meta.json"), "mock::metadata")
            r = lib.AddItem(Path(f"s{i}/reads.fq"), "mock::reads", parents=[m])
            a = lib.AddItem(Path(f"s{i}/asm.fa"), "mock::assembly", parents=[r])
            b = lib.AddItem(Path(f"s{i}/out.bam"), "mock::bam", parents=[a])
            sample_map[i] = {"meta": m, "reads": r, "asm": a, "bam": b}

        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        results = list(loaded.Trace("mock::bam", "mock::metadata"))
        assert len(results) == 8

        results = list(loaded.Trace("mock::bam", "mock::reads"))
        assert len(results) == 8

        results = list(loaded.Trace("mock::metadata", "mock::bam"))
        assert len(results) == 8

        bam_to_meta = {str(b.path): str(m.path) for b, m in loaded.Trace("mock::bam", "mock::metadata")}
        for i in range(8):
            bam_path = str(sample_map[i]["bam"])
            meta_path = str(sample_map[i]["meta"])
            assert bam_to_meta[bam_path] == meta_path


class TestDataInstanceLibraryRenameByParent:
    @pytest.fixture
    def temp_dir(self):
        d = tempfile.mkdtemp()
        yield Path(d)
        shutil.rmtree(d)

    @pytest.fixture
    def mock_types(self, temp_dir) -> Path:
        types = DataTypeLibrary()
        types["metadata"] = Endpoint(properties={"metadata"})
        types["reads"] = Endpoint(properties={"reads"})
        types["assembly"] = Endpoint(properties={"assembly"})
        types["qc_stats"] = Endpoint(properties={"qc_stats"})
        types["bam"] = Endpoint(properties={"bam"})
        types_path = temp_dir / "mock_types.yml"
        types.Save(types_path)
        return types_path

    def _make_lib(self, temp_dir, mock_types, name="lib"):
        lib_path = temp_dir / name
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(mock_types, namespace="mock")
        return lib, lib_path

    def _make_file(self, lib_path, rel_path):
        p = lib_path / rel_path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("content")


    def test_basic_rename(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "s1/sample_A.json")
        self._make_file(lib_path, "s1/abc123.fq")
        self._make_file(lib_path, "s1/def456.fa")
        m = lib.AddItem(Path("s1/sample_A.json"), "mock::metadata")
        r = lib.AddItem(Path("s1/abc123.fq"), "mock::reads", parents=[m])
        a = lib.AddItem(Path("s1/def456.fa"), "mock::assembly", parents=[r])
        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        loaded.RenameByParent("mock::metadata")

        assert Path("s1/sample_A.fq") in loaded.manifest
        assert Path("s1/sample_A.fa") in loaded.manifest
        assert Path("s1/sample_A.json") in loaded.manifest
        assert loaded.manifest[Path("s1/sample_A.fq")] == "mock::reads"
        assert loaded.manifest[Path("s1/sample_A.fa")] == "mock::assembly"

    def test_skips_items_without_matching_parent(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "orphan.fa")
        self._make_file(lib_path, "sample.json")
        self._make_file(lib_path, "linked.fq")
        lib.AddItem(Path("orphan.fa"), "mock::assembly")
        m = lib.AddItem(Path("sample.json"), "mock::metadata")
        lib.AddItem(Path("linked.fq"), "mock::reads", parents=[m])
        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        loaded.RenameByParent("mock::metadata")

        assert Path("orphan.fa") in loaded.manifest

    def test_collision_adds_hash(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "sample.json")
        self._make_file(lib_path, "hash1.fa")
        self._make_file(lib_path, "hash2.fq")
        m = lib.AddItem(Path("sample.json"), "mock::metadata")
        a1 = lib.AddItem(Path("hash1.fa"), "mock::assembly", parents=[m])
        a2 = lib.AddItem(Path("hash2.fq"), "mock::reads", parents=[m])

        lib2, lib_path2 = self._make_lib(temp_dir, mock_types, name="lib2")
        self._make_file(lib_path2, "sample.json")
        self._make_file(lib_path2, "hash1.json")
        m = lib2.AddItem(Path("sample.json"), "mock::metadata")
        r = lib2.AddItem(Path("hash1.json"), "mock::reads", parents=[m])
        lib2.Save()
        loaded = DataInstanceLibrary.Load(lib_path2)

        loaded.RenameByParent("mock::metadata")

        renamed_reads = [p for p in loaded.manifest if loaded.manifest[p] == "mock::reads"]
        assert len(renamed_reads) == 1
        name = renamed_reads[0].name
        assert name.startswith("sample_") and name.endswith(".json")
        assert name != "sample.json"

    def test_no_collision_across_directories(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        for d in ["dir1", "dir2"]:
            self._make_file(lib_path, f"{d}/sample.json")
            self._make_file(lib_path, f"{d}/hash.fq")
            m = lib.AddItem(Path(f"{d}/sample.json"), "mock::metadata")
            lib.AddItem(Path(f"{d}/hash.fq"), "mock::reads", parents=[m])
        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        loaded.RenameByParent("mock::metadata")

        assert Path("dir1/sample.fq") in loaded.manifest
        assert Path("dir2/sample.fq") in loaded.manifest

    def test_filesystem_reflects_rename(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "sample_A.json")
        self._make_file(lib_path, "abc123.fq")
        m = lib.AddItem(Path("sample_A.json"), "mock::metadata")
        lib.AddItem(Path("abc123.fq"), "mock::reads", parents=[m])
        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        loaded.RenameByParent("mock::metadata")

        assert not (lib_path / "abc123.fq").exists()
        assert (lib_path / "sample_A.fq").exists()
        assert (lib_path / "sample_A.json").exists()

    def test_save_load_roundtrip(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "s1/sample_A.json")
        self._make_file(lib_path, "s1/hash1.fq")
        self._make_file(lib_path, "s1/hash2.fa")
        m = lib.AddItem(Path("s1/sample_A.json"), "mock::metadata")
        r = lib.AddItem(Path("s1/hash1.fq"), "mock::reads", parents=[m])
        a = lib.AddItem(Path("s1/hash2.fa"), "mock::assembly", parents=[r])
        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        loaded.RenameByParent("mock::metadata")

        reloaded = DataInstanceLibrary.Load(lib_path)
        assert Path("s1/sample_A.fq") in reloaded.manifest
        assert Path("s1/sample_A.fa") in reloaded.manifest
        assert reloaded.manifest[Path("s1/sample_A.fq")] == "mock::reads"
        assert reloaded.manifest[Path("s1/sample_A.fa")] == "mock::assembly"

        assert Path("s1/sample_A.fq") in reloaded.parents
        parent_names = {p.name for p in reloaded.parents[Path("s1/sample_A.fq")]}
        assert "mock::metadata" in parent_names

    def test_manifest_unchanged_on_error(self, temp_dir, mock_types):
        lib, lib_path = self._make_lib(temp_dir, mock_types)
        self._make_file(lib_path, "sample.json")
        self._make_file(lib_path, "hash1.fq")
        m = lib.AddItem(Path("sample.json"), "mock::metadata")
        lib.AddItem(Path("hash1.fq"), "mock::reads", parents=[m])
        lib.Save()
        loaded = DataInstanceLibrary.Load(lib_path)

        (lib_path / "hash1.fq").unlink()

        original_manifest = dict(loaded.manifest)
        with pytest.raises(Exception):
            loaded.RenameByParent("mock::metadata")

        assert loaded.manifest == original_manifest
