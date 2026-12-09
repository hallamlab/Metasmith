# DAS Tool consolidates the contig2bin tables of whichever binners a target names
# as its member set -- engcyc full takes MetaBAT2, SemiBin2 and COMEBin, engcyc lite
# MetaDecoder in place of COMEBin. A target that names no set gets the lite binners. It needs none of the binners' own bin FASTAs --
# `-i` takes each binner's contig2bin TABLE and `-c` the whole assembly, and
# DAS_Tool cuts its own winning bins out of that assembly itself. Its
# `Fasta_to_Contig2Bin` helper (bin fastas -> table) is therefore not wired
# in here: this library already produces the tables directly.
#
# It also takes `-p` externally-predicted proteins in prodigal's own fasta
# format (>contigID_geneNo), which is exactly what transforms/metagenomics/
# prodigal.py's sequences::assembly_orfs already is -- checked by running pprodigal on
# a synthetic assembly and comparing the header shape against DAS_Tool's own
# `--help` and its DAS_Tool.R (`contig_id := gsub('_[0-9]+$','', protein_id)`).
# So gene prediction is not duplicated at runtime: this transform skips
# DAS_Tool's own prodigal call by handing it prodigal.py's output.
import glob
from pathlib import Path
from metasmith.python_api import *

lib   = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()

# The image bundles the SCG reference (db/{bac,arc}.{all,scg}.faa + .scg.lookup,
# ~83 MB) at its --dbDirectory default, so no separate reference input exists
# to require. See resources/env/das_tool.env for what was checked.
image    = model.AddRequirement(lib.GetType("env::das_tool.env"))
asm      = model.AddRequirement(lib.GetType("sequences::assembly"))
orfs     = model.AddRequirement(lib.GetType("sequences::assembly_orfs"), parents={asm})
tables   = model.AddRequirement(lib.GetType("binning::raw_contig_to_bin_table"), parents={asm}, variadic=True,
                                default=[lib.GetType(f"binning::{b}_contig_to_bin_table") for b in ("metabat2", "semibin2", "metadecoder")])

bin_fasta = model.AddProduct(lib.GetType("sequences::das_tool_bin_fasta"))
table     = model.AddProduct(lib.GetType("binning::das_tool_contig_to_bin_table"))
summary   = model.AddProduct(lib.GetType("binning::das_tool_summary"))


def _strip_our_header(src: Path, dst: Path) -> None:
    # metabat2.py and (empirically) SemiBin2 itself both write a literal
    # "contig\tbin" header row; comebin_res.tsv has none. DAS_Tool's own
    # reader is unconditionally headerless (`fread(..., header=F)`) and takes
    # row one as data, so an un-stripped header becomes a phantom contig
    # literally named "contig" -- and DAS_Tool halts rather than ignoring it:
    # "Error: Contigs of contig2bin files not found in assembly: 2 / contig, /
    # contig", reproduced against real fir output before this check existed.
    with open(src) as f:
        lines = f.readlines()
    if lines and lines[0].split("\t")[0].strip().lower() == "contig":
        lines = lines[1:]
    dst.write_text("".join(lines))


# DAS_Tool 1.1.7 exits 1 with this line when no candidate bin reaches --score_threshold.
NO_BINS = "No bins with bin-score >0.5 found"
SUMMARY_HEADER = "bin\tbin_set\tunique_SCGs\tredundant_SCGs\tSCG_set\tsize\tcontigs\tN50\tbin_score\tSCG_completeness\tSCG_redundancy\n"


def _warn_no_bins(evals: Path) -> None:
    rows = [x.split("\t") for x in evals.read_text().splitlines()[1:]] if evals.exists() else []
    best = max(rows, key=lambda r: float(r[8]), default=None)
    Log.Warn(
        f"DAS Tool kept no bin: none of {len(rows)} candidate bins scored above 0.5"
        + (f"; the best, {best[0]} from {best[1]}, scored {float(best[8]):.3f} at {best[9]}% completeness" if best else "")
        + f". Every candidate's score is in {evals}. No MAG steps run for this assembly."
    )


def protocol(context: ExecutionContext):
    iasm = context.Input(asm)
    iorfs = context.Input(orfs)

    threads = context.params.get("cpus", 16)
    outbase = "das_tool"

    labels, clean = [], []
    for member in context.Inputs(tables):
        label = member.type_name.split("::")[-1].removesuffix("_contig_to_bin_table")
        path = Path(f"{label}.clean.tsv")
        _strip_our_header(member.path.local, path)
        labels.append(label)
        clean.append(str(path))

    # DAS_Tool writes its .scg and diamond files beside the protein file, by the path
    # it is given; through a link here, so they land in this work dir and not in the
    # cached ORF product.
    _cmd = f"""
        ln -s "{iorfs.container}" proteins.faa
        DAS_Tool \\
            -i {",".join(clean)} \\
            -l {",".join(labels)} \\
            -c {iasm.container} \\
            -p proteins.faa \\
            -o {outbase} \\
            -t {threads} \\
            --write_bins --write_bin_evals \
        || grep -q "{NO_BINS}" {outbase}_DASTool.log
    """
    context.ExecWithEnv(env=image, cmd=_cmd)

    contig2bin = Path(f"{outbase}_DASTool_contig2bin.tsv")
    summary_file = Path(f"{outbase}_DASTool_summary.tsv")
    bins_dir = Path(f"{outbase}_DASTool_bins")
    if not contig2bin.exists() and NO_BINS in Path(f"{outbase}_DASTool.log").read_text():
        # A data outcome, not a tool failure: the run goes on with no MAGs.
        _warn_no_bins(Path(f"{outbase}_allBins.eval"))
        contig2bin.write_text("")
        summary_file.write_text(SUMMARY_HEADER)
    assert contig2bin.exists(), f"DAS_Tool wrote no {contig2bin}"
    assert summary_file.exists(), f"DAS_Tool wrote no {summary_file}"

    bin_files = sorted(glob.glob(f"{bins_dir}/*.fa"))
    Log.Info(f"DAS Tool consolidated {len(bin_files)} bins")

    outputs = []
    for i, bin_path in enumerate(bin_files):
        out_bin = context.Output(bin_fasta, i=i)
        out_bin.local.write_bytes(Path(bin_path).read_bytes())
        outputs.append({bin_fasta: out_bin.local})

    otable = context.Output(table)
    with open(otable.local, "w") as f:
        f.write("contig\tbin\n")
        f.write(contig2bin.read_text())

    osummary = context.Output(summary)
    osummary.local.write_bytes(summary_file.read_bytes())

    return ExecutionResult(
        manifest=outputs + [{table: otable.local, summary: osummary.local}],
        success=otable.local.exists() and osummary.local.exists(),
    )


TransformInstance(
    protocol=protocol,
    model=model,
    group_by=asm,
    may_be_empty=[bin_fasta],
    resources=Resources(
        cpus=16,
        memory=Size.GB(32),
        duration=Duration(hours=4),
    ),
)
