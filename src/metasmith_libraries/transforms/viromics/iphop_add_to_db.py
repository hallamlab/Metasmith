# Antonio's step 21b: the survey's own MAGs become iPHoP's host set before any host is
# predicted. This is one of the two transforms that make the viral and MAG lanes one
# template rather than two.
#
# `iphop add_to_db` keeps a base host only when the GTDB-Tk tree it is handed names that
# host's representative (master_add_to_db.add_to_genome_file, 1.4.2), and predict drops
# every hit to a host missing from the resulting Host_Genomes.tsv (dataprep.filter_hits).
# The README's own example passes a tree of GTDB plus the MAGs and gets "GTDB genomes and
# the additional MAGs ... but not the GEM or IMG genomes". A tree of the MAGs alone, which
# `gtdbtk de_novo_wf --skip_gtdb_refs` builds in minutes, therefore makes the MAGs the
# whole host set. The base database is still required: add_to_db extends its blast, WIsH,
# VHM and PHP stores, and predict reads its RaFAH and classifier models.
#
# CAUTION a domain with no tree here makes add_to_db fall back to the base database's tree
# for that domain, and with it to every base host of that domain. A survey without three
# archaeal MAGs from two lineages predicts archaeal hosts from the shipped database.
#
# The collected slots are joined on bin id inside the task, not by lineage: classify_wf
# runs on the quality pool as a whole, and its `user_genome` column names the bin file.
import textwrap
from collections import Counter
from pathlib import Path
from metasmith.python_api import *

lib     = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model   = Transform()

image   = model.AddRequirement(lib.GetType("env::iphop.env"))
gtdbtk  = model.AddRequirement(lib.GetType("env::gtdbtk.env"))
gtdb    = model.AddRequirement(lib.GetType("ref::gtdb"))
base    = model.AddRequirement(lib.GetType("ref::iphop_db"))
study   = model.AddRequirement(lib.GetType("viromics::contig_study"))
bin     = model.AddRequirement(lib.GetType("binning_local::quality_bin_fasta"), parents={study})
cluster = model.AddRequirement(lib.GetType("binning_local::cluster_table"), parents={study})
tax     = model.AddRequirement(lib.GetType("taxonomy::gtdbtk_quality"), parents={study, bin})

out_db  = model.AddProduct(lib.GetType("viromics::iphop_augmented_db"))

DOMAINS = {"d__Bacteria": "bacteria", "d__Archaea": "archaea"}


def _centroids(tables) -> set[str]:
    keep = set()
    for handle in tables:
        with open(handle.local) as f:
            header = f.readline().rstrip("\n").split("\t")
            col = {n: i for i, n in enumerate(header)}
            missing = [c for c in ("bin_id", "is_centroid_95") if c not in col]
            assert not missing, (
                f"{handle.local.name} has no {missing}; header was {header}. "
                "skani_dedup writes this shape -- a rename is a defect there."
            )
            for line in f:
                if not line.strip():
                    continue
                r = line.rstrip("\n").split("\t")
                if r[col["is_centroid_95"]] == "1":
                    keep.add(r[col["bin_id"]])
    return keep


def _classifications(tables) -> dict[str, str]:
    lineage = {}
    for handle in tables:
        with open(handle.local) as f:
            header = f.readline().rstrip("\n").split("\t")
            col = {n: i for i, n in enumerate(header)}
            for line in f:
                r = line.rstrip("\n").split("\t")
                if len(r) > col["classification"] and r[col["classification"]].startswith("d__"):
                    lineage[r[col["user_genome"]]] = r[col["classification"]]
    return lineage


# --skip_gtdb_refs roots on the user genomes, so the outgroup must be one of them: the
# rarest taxon at the deepest rank that leaves an ingroup.
def _outgroup(lineages: list[list[str]]):
    n = len(lineages)
    if n < 3:
        return None
    for rank in range(1, 6):
        counts = Counter(l[rank] for l in lineages if len(l) > rank and len(l[rank]) > 3)
        split = [t for t, c in counts.items() if c < n]
        if split:
            return min(split, key=lambda t: (counts[t], t))
    return None


def protocol(context: ExecutionContext):
    ibase = context.Input(base)
    igtdb = context.Input(gtdb)
    threads = context.params.get("cpus", 8)
    failed = ExecutionResult(manifest=[], success=False)

    keep = _centroids(context.InputGroup(cluster))
    lineage = _classifications(context.InputGroup(tax))
    Log.Info(f"{len(keep)} centroid bins across the survey, {len(lineage)} with a GTDB-Tk classification")

    # One fasta per genome, named for the genome: add_to_db matches the basename against
    # the tree's leaf labels, and de_novo_wf labels a leaf by its file's stem.
    mag_dir = Path("mags")
    by_domain = {d: [] for d in DOMAINS.values()}
    for handle in context.InputGroup(bin):
        stem = handle.local.stem
        if stem not in keep:
            continue
        domain = DOMAINS.get(lineage.get(stem, "").split(";")[0])
        if domain is None:
            Log.Warn(f"{stem} has no bacterial or archaeal classification; it cannot be placed in a tree")
            continue
        dest = mag_dir/f"{stem}.fna"
        dest.parent.mkdir(exist_ok=True)
        dest.write_bytes(handle.local.read_bytes())
        by_domain[domain].append(stem)

    Path("custom_taxonomy.tsv").write_text(
        "".join(f"{g}\t{lineage[g]}\n" for gs in by_domain.values() for g in gs))

    runs = []
    for domain, genomes in by_domain.items():
        outgroup = _outgroup([lineage[g].split(";") for g in genomes])
        if outgroup is None:
            Log.Warn(f"{len(genomes)} {domain} MAGs leave no outgroup; iPHoP keeps the base database's {domain} hosts")
            continue
        Log.Info(f"{len(genomes)} {domain} MAGs, rooted on {outgroup}")
        gdir = Path(f"genomes_{domain}")
        gdir.mkdir()
        for g in genomes:
            (gdir/f"{g}.fna").symlink_to(Path("..")/mag_dir/f"{g}.fna")
        # A non-zero exit is tolerated except an OOM kill: the domain is then reported
        # missing below, as for a domain with too few MAGs.
        runs.append(f"""
            gtdbtk de_novo_wf --genome_dir {gdir} --{domain} --skip_gtdb_refs \\
                --custom_taxonomy_file custom_taxonomy.tsv --outgroup_taxon {outgroup} \\
                --extension fna --cpus {threads} --force --out_dir gtdb_dir --tmpdir "$PWD/tmp" \\
                || {{ c=$?; case $c in 125|137) exit $c ;; esac; }}
        """)
    if not runs:
        Log.Error("no domain has a tree of this survey's MAGs, so iPHoP would have no host from it")
        return failed

    context.ExecWithEnv(
        env=gtdbtk,
        exports={"GTDBTK_DATA_PATH": igtdb.container},
        cmd="mkdir -p gtdb_dir tmp\n" + "\n".join(runs),
    )
    trees = sorted(Path("gtdb_dir/infer").glob("gtdbtk.*.decorated.tree-taxonomy"))
    if not trees:
        Log.Error("de_novo_wf wrote no decorated tree")
        return failed
    Log.Info(f"decorated trees: {[t.name for t in trees]}")

    context.ExecWithEnv(
        env=image,
        cmd=f"iphop add_to_db --fna_dir {mag_dir} --gtdb_dir ./gtdb_dir "
            f"--db_dir {ibase.container} --out_dir ./iphop_augmented -t {threads}",
    )

    # add_to_db's output is not a database on its own. It omits `db/wish_data/` and more,
    # it symlinks rafah_data and rewish_models into the base, and its Host_Genomes is a
    # BLAST alias naming the base volumes and the new genomes by ABSOLUTE path, the second
    # being this task's own work dir, gone once the product is promoted. Each is
    # hardlinked in from the base and the alias is made relative, so the product reads
    # nothing outside itself. That needs one filesystem with the cache, hence `noscratch`,
    # and the host's shell, because the protocol's container reaches the work dir and the
    # base through two binds of that filesystem, and link() refuses to cross them (EXDEV).
    relocate = Path("relocate_db.sh")
    relocate.write_text(textwrap.dedent(f"""
        set -euo pipefail
        B=$(readlink -f {ibase.external})
        A={context.external_cwd}/iphop_augmented
        for sub in db db_infos; do
            for src in $B/$sub/*; do
                dst="$A/$sub/$(basename "$src")"
                [ -e "$dst" ] || [ -L "$dst" ] || cp -al "$src" "$dst"
            done
        done
        find $A -maxdepth 2 -type l | while read -r link; do
            target=$(readlink -f "$link")
            rm "$link"
            cp -al "$target" "$link"
        done
        mkdir $A/db/Host_Genomes/base
        cp -al $B/db/Host_Genomes/. $A/db/Host_Genomes/base/
        sed -i 's|^DBLIST .*|DBLIST "base/Host_Genomes" "New_host_genomes"|' $A/db/Host_Genomes/Host_Genomes.nal
    """))
    res = context.external_shell.Exec(f"bash {context.external_cwd/relocate}", timeout=None, history=True)
    if res.exit_code != 0:
        Log.Error(f"relocating the augmented database exited [{res.exit_code}]")
        return failed

    staged = Path("iphop_augmented")
    for half in ("db", "db_infos", "db/wish_data"):
        assert (staged/half).is_dir(), f"augmented database is missing {half}/"
    o = context.Output(out_db)
    staged.rename(o.local)

    return ExecutionResult(manifest=[{out_db: o.local}], success=o.local.exists())


TransformInstance(
    protocol=protocol,
    model=model,
    group_by=study,
    labels=["noscratch"],
    output_signature={out_db: "iphop_db"},
    # On fir with 42 MAGs against Jun25_rw, add_to_db took 3 m 20 s and 19.8 GB. The
    # de_novo_wf runs gene-call and align the MAGs alone, and FastTree sees only them.
    resources=Resources(cpus=16, memory=Size.GB(32), duration=Duration(hours=4)),
)
