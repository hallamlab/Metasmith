import pytest
import tempfile
import shutil
from pathlib import Path

from metasmith.models.libraries import DataInstanceLibrary, DataTypeLibrary
from metasmith.models.solver import Endpoint, Transform, solve_by_mcts


class TestEndToEndBinningWorkflow:
    @pytest.fixture
    def temp_dir(self):
        d = tempfile.mkdtemp()
        yield Path(d)
        shutil.rmtree(d)

    @pytest.fixture
    def binning_types(self, temp_dir) -> Path:
        types = DataTypeLibrary()

        types["read_metadata"] = Endpoint(properties={"read_metadata"})
        types["reads"] = Endpoint(properties={"reads"})
        types["short_reads"] = Endpoint(properties={"reads", "read_length:short"})
        types["long_reads"] = Endpoint(properties={"reads", "read_length:long"})
        types["read_qc_stats"] = Endpoint(properties={"read_qc_stats"})
        types["assembly"] = Endpoint(properties={"assembly"})

        types["bam"] = Endpoint(properties={"bam"})
        types["metabat2_bins"] = Endpoint(properties={"bins", "method:metabat2"})
        types["semibin2_bins"] = Endpoint(properties={"bins", "method:semibin2"})
        types["comebin_bins"] = Endpoint(properties={"bins", "method:comebin"})

        types_path = temp_dir / "binning_types.yml"
        types.Save(types_path)
        return types_path

    @pytest.fixture
    def binning_transforms(self):
        transforms = {}

        seqkit = Transform()
        seqkit.AddRequirement(properties={"reads"})
        seqkit.AddProduct(properties={"read_qc_stats"})
        transforms["seqkit_reads"] = seqkit

        asm_stats = Transform()
        meta = asm_stats.AddRequirement(properties={"read_metadata"})
        reads = asm_stats.AddRequirement(properties={"reads"}, parents={meta})
        asm_stats.AddRequirement(properties={"read_qc_stats"}, parents={reads})
        asm_stats.AddRequirement(properties={"assembly"}, parents={reads})
        asm_stats.AddProduct(properties={"bam"})
        transforms["assembly_stats"] = asm_stats

        metabat2 = Transform()
        asm = metabat2.AddRequirement(properties={"assembly"})
        metabat2.AddRequirement(properties={"bam"}, parents={asm})
        metabat2.AddProduct(properties={"bins", "method:metabat2"})
        transforms["metabat2"] = metabat2

        semibin2 = Transform()
        asm = semibin2.AddRequirement(properties={"assembly"})
        semibin2.AddRequirement(properties={"bam"}, parents={asm})
        semibin2.AddProduct(properties={"bins", "method:semibin2"})
        transforms["semibin2"] = semibin2

        comebin = Transform()
        asm = comebin.AddRequirement(properties={"assembly"})
        comebin.AddRequirement(properties={"bam"}, parents={asm})
        comebin.AddProduct(properties={"bins", "method:comebin"})
        transforms["comebin"] = comebin

        return transforms

    def create_sample_inputs(
        self, lib: DataInstanceLibrary, n_samples: int = 30
    ) -> list[dict]:
        samples = []

        for i in range(n_samples):
            sample_id = f"sample_{i:03d}"
            is_long = i >= n_samples // 2
            length_class = "long" if is_long else "short"

            sample_dir = lib.location / sample_id
            sample_dir.mkdir(parents=True, exist_ok=True)

            (sample_dir / "metadata.json").write_text(
                f'{{"length_class": "{length_class}"}}'
            )
            (sample_dir / "reads.fq.gz").write_text("")
            (sample_dir / "stats.json").write_text('{"mean_quality": 25}')
            (sample_dir / "assembly.fasta").write_text(">contig_1\nACGT\n")

            reads_type = "test::long_reads" if is_long else "test::short_reads"

            meta_path = lib.AddItem(
                path=Path(f"{sample_id}/metadata.json"),
                dtype="test::read_metadata",
            )

            reads_path = lib.AddItem(
                path=Path(f"{sample_id}/reads.fq.gz"),
                dtype=reads_type,
                parents=[meta_path],
            )

            stats_path = lib.AddItem(
                path=Path(f"{sample_id}/stats.json"),
                dtype="test::read_qc_stats",
                parents=[reads_path],
            )

            asm_path = lib.AddItem(
                path=Path(f"{sample_id}/assembly.fasta"),
                dtype="test::assembly",
                parents=[reads_path],
            )

            samples.append({
                "id": sample_id,
                "meta": meta_path,
                "reads": reads_path,
                "stats": stats_path,
                "assembly": asm_path,
                "is_long": is_long,
            })

        return samples

    def verify_lineage_preserved(self, lib: DataInstanceLibrary, samples: list[dict]):
        for sample in samples[:2]:
            stats_path = sample["stats"]
            reads_path = sample["reads"]
            meta_path = sample["meta"]

            assert stats_path in lib.parents, f"stats should have parents"
            stats_parents = {p.path for p in lib.parents[stats_path]}
            assert reads_path in stats_parents, f"stats should have reads as parent"

            assert meta_path in stats_parents, f"stats should have meta as grandparent"

            assert reads_path in lib.parents, f"reads should have parents"
            reads_parents = {p.path for p in lib.parents[reads_path]}
            assert meta_path in reads_parents, f"reads should have meta as parent"

    def get_given_endpoints(self, lib: DataInstanceLibrary) -> list[set[Endpoint]]:
        given = []
        for sv in lib.AsSamples("test::assembly"):
            eps = set()
            for path, name, endpoint in sv.Iterate():
                eps.add(endpoint)
            given.append(eps)
        return given

    def verify_workflow(
        self, given: list[set[Endpoint]], transforms: dict[str, Transform]
    ) -> tuple[bool, set[str]]:
        transform_to_name = {t: name for name, t in transforms.items()}

        target = Transform()
        target.AddRequirement(properties={"bins", "method:metabat2"})
        target.AddRequirement(properties={"bins", "method:semibin2"})
        target.AddRequirement(properties={"bins", "method:comebin"})

        sol = solve_by_mcts(
            given=given,
            target=target,
            transforms=list(transforms.values()),
        )

        used_transforms = set()
        for app in sol.dependency_plan:
            if app.transform in transform_to_name:
                used_transforms.add(transform_to_name[app.transform])

        return sol.complete, used_transforms

    def test_fresh_inputs_no_seqkit(self, temp_dir, binning_types, binning_transforms):
        lib_path = temp_dir / "inputs.xgdb"
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(binning_types, namespace="test")

        samples = self.create_sample_inputs(lib, n_samples=30)
        lib.Save()

        given = self.get_given_endpoints(lib)
        complete, transform_names = self.verify_workflow(given, binning_transforms)

        assert complete, "Workflow should complete"
        assert "seqkit_reads" not in transform_names, \
            f"seqkit_reads should NOT be in workflow, got: {transform_names}"
        assert "assembly_stats" in transform_names, \
            f"assembly_stats should be in workflow"
        assert "metabat2" in transform_names, "metabat2 should be in workflow"
        assert "semibin2" in transform_names, "semibin2 should be in workflow"
        assert "comebin" in transform_names, "comebin should be in workflow"

    def test_cached_inputs_no_seqkit(self, temp_dir, binning_types, binning_transforms):
        lib_path = temp_dir / "inputs.xgdb"

        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(binning_types, namespace="test")
        samples = self.create_sample_inputs(lib, n_samples=30)
        lib.Save()

        loaded_lib = DataInstanceLibrary.Load(lib_path)

        self.verify_lineage_preserved(loaded_lib, samples)
        loaded_lib.Save()
        loaded_lib = DataInstanceLibrary.Load(lib_path)
        self.verify_lineage_preserved(loaded_lib, samples)

        given = self.get_given_endpoints(loaded_lib)
        complete, transform_names = self.verify_workflow(given, binning_transforms)

        assert complete, "Workflow should complete with cached inputs"
        assert "seqkit_reads" not in transform_names, \
            f"seqkit_reads should NOT be in workflow with cached inputs, got: {transform_names}"
        assert "assembly_stats" in transform_names
        assert "metabat2" in transform_names
        assert "semibin2" in transform_names
        assert "comebin" in transform_names

    def test_stats_without_lineage_triggers_seqkit(
        self, temp_dir, binning_types, binning_transforms
    ):
        lib_path = temp_dir / "inputs.xgdb"
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(binning_types, namespace="test")

        sample_dir = lib.location / "sample_000"
        sample_dir.mkdir(parents=True, exist_ok=True)

        (sample_dir / "metadata.json").write_text('{"length_class": "short"}')
        (sample_dir / "reads.fq.gz").write_text("")
        (sample_dir / "stats.json").write_text('{"mean_quality": 25}')
        (sample_dir / "assembly.fasta").write_text(">contig_1\nACGT\n")

        meta_path = lib.AddItem(
            path=Path("sample_000/metadata.json"),
            dtype="test::read_metadata",
        )
        reads_path = lib.AddItem(
            path=Path("sample_000/reads.fq.gz"),
            dtype="test::short_reads",
            parents=[meta_path],
        )
        stats_path = lib.AddItem(
            path=Path("sample_000/stats.json"),
            dtype="test::read_qc_stats",
            parents=[],
        )
        asm_path = lib.AddItem(
            path=Path("sample_000/assembly.fasta"),
            dtype="test::assembly",
            parents=[reads_path],
        )

        lib.Save()

        loaded = DataInstanceLibrary.Load(lib_path)
        given = self.get_given_endpoints(loaded)
        complete, transform_names = self.verify_workflow(given, binning_transforms)

        assert complete, "Workflow should still complete"
        assert "seqkit_reads" in transform_names, \
            "seqkit_reads SHOULD be included when stats lacks lineage"

    def test_parent_chain_depth(self, temp_dir, binning_types):
        lib_path = temp_dir / "inputs.xgdb"
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(binning_types, namespace="test")

        sample_dir = lib.location / "sample_000"
        sample_dir.mkdir(parents=True, exist_ok=True)

        (sample_dir / "metadata.json").write_text('{}')
        (sample_dir / "reads.fq.gz").write_text("")
        (sample_dir / "stats.json").write_text('{}')

        meta = lib.AddItem(Path("sample_000/metadata.json"), "test::read_metadata")
        reads = lib.AddItem(Path("sample_000/reads.fq.gz"), "test::short_reads", parents=[meta])
        stats = lib.AddItem(Path("sample_000/stats.json"), "test::read_qc_stats", parents=[reads])

        lib.Save()

        loaded = DataInstanceLibrary.Load(lib_path)

        stats_inst = loaded.Get(stats)
        stats_endpoint = stats_inst.dtype

        assert len(stats_endpoint.parents) >= 1, "stats should have parents"

        reads_parent = None
        for p in stats_endpoint.parents:
            if "reads" in str(p.properties):
                reads_parent = p
                break

        assert reads_parent is not None, "stats should have reads as parent"

        assert len(reads_parent.parents) >= 1, \
            "reads parent should have its own parents (metadata)"

        meta_grandparent = None
        for gp in reads_parent.parents:
            if "read_metadata" in str(gp.properties):
                meta_grandparent = gp
                break

        assert meta_grandparent is not None, \
            "reads parent should have read_metadata as grandparent"

    def test_target_satisfied_by_given(self, temp_dir, binning_types, binning_transforms):
        lib_path = temp_dir / "inputs.xgdb"
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(binning_types, namespace="test")

        sample_dir = lib.location / "sample_000"
        sample_dir.mkdir(parents=True, exist_ok=True)

        (sample_dir / "metadata.json").write_text('{"length_class": "short"}')
        (sample_dir / "reads.fq.gz").write_text("")
        (sample_dir / "stats.json").write_text('{"mean_quality": 25}')
        (sample_dir / "assembly.fasta").write_text(">contig_1\nACGT\n")
        (sample_dir / "aligned.bam").write_text("")
        (sample_dir / "bins.fa").write_text(">bin_1\nACGT\n")

        meta = lib.AddItem(Path("sample_000/metadata.json"), "test::read_metadata")
        reads = lib.AddItem(Path("sample_000/reads.fq.gz"), "test::short_reads", parents=[meta])
        stats = lib.AddItem(Path("sample_000/stats.json"), "test::read_qc_stats", parents=[reads])
        asm = lib.AddItem(Path("sample_000/assembly.fasta"), "test::assembly", parents=[reads])
        bam = lib.AddItem(Path("sample_000/aligned.bam"), "test::bam", parents=[asm])
        bins = lib.AddItem(Path("sample_000/bins.fa"), "test::metabat2_bins", parents=[asm])

        lib.Save()

        loaded = DataInstanceLibrary.Load(lib_path)
        given = self.get_given_endpoints(loaded)

        target = Transform()
        target.AddRequirement(properties={"bins", "method:metabat2"})

        sol = solve_by_mcts(
            given=given,
            target=target,
            transforms=list(binning_transforms.values()),
        )

        assert sol.complete, "Should complete when target already satisfied"

        transform_to_name = {t: name for name, t in binning_transforms.items()}
        used_transforms = set()
        for app in sol.dependency_plan:
            if app.transform in transform_to_name:
                used_transforms.add(transform_to_name[app.transform])

        assert "metabat2" not in used_transforms, \
            "metabat2 should not be in workflow when bins already given"
