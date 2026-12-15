"""Load the published dataset into PostGIS under a run label. The product is a receipt with the row counts."""
import re
import shlex
from pathlib import Path, PurePosixPath

from metasmith.python_api import *

lib        = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model      = Transform()
image      = model.AddRequirement(lib.GetType("env::geoquery.env"))
table      = model.AddRequirement(lib.GetType("geoquery::aoi_table"))
dataset    = model.AddRequirement(lib.GetType("geoquery::dataset_with_images"), parents={table})
connection = model.AddRequirement(lib.GetType("geoquery::postgis_connection"), parents={table})
run        = model.AddRequirement(lib.GetType("geoquery::run_label"), parents={table})
receipt    = model.AddProduct(lib.GetType("geoquery::load_receipt"))

LIBPQ = {"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGSSLMODE"}
KEYS = LIBPQ | {"PGPASSFILE", "SITE_CODE", "ARCHIVE"}
PASSFILE = PurePosixPath("/run/secrets/pgpass")
LABEL = re.compile(r"[A-Za-z0-9._-]+")


def read_settings(path: Path) -> dict[str, str]:
    settings = {}
    for n, line in enumerate(path.read_text().splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip().strip("'\"")
        if not sep or key not in KEYS:
            # Named by line only: a misplaced password must not reach the log.
            raise ValueError(f"connection file line {n} is not KEY=VALUE with a key of {sorted(KEYS)}")
        settings[key] = value
    missing = {"PGHOST", "PGDATABASE", "PGUSER", "PGPASSFILE", "SITE_CODE", "ARCHIVE"} - settings.keys()
    if missing:
        raise ValueError(f"connection file is missing {sorted(missing)}")
    for key in ("PGPASSFILE", "ARCHIVE"):
        if not Path(settings[key]).is_absolute():
            raise ValueError(f"connection file: {key} must be an absolute path")
    return settings


def prepare_host(context: ExecutionContext, passfile: Path, src: Path, root: Path, label: str) -> None:
    # This module may run in a container that sees neither path, so the host's shell does both jobs.
    # The database stores <ARCHIVE>/<label>/<path> as each file's address, so the copy
    # lands before the load and is never overwritten.
    q = lambda p: shlex.quote(str(p))
    dst, partial = q(root/label), q(root/f".{label}.partial")
    res = context.external_shell.Exec(
        f"( [ -f {q(passfile)} ] || {{ echo 'PGPASSFILE is not a file on this host'; exit 1; }}; "
        f"if [ -e {dst} ]; then diff -rq {q(src)} {dst} "
        f"|| {{ echo 'the archive already holds a different dataset under this run label'; exit 1; }}; "
        f"else mkdir -p {q(root)} && rm -rf {partial} && cp -rL {q(src)} {partial} && mv {partial} {dst}; fi )",
        timeout=None, history=True,
    )
    if res.exit_code != 0:
        raise RuntimeError("could not prepare the load: " + "\n".join([*res.out, *res.err]))


def protocol(context: ExecutionContext):
    settings = read_settings(context.Input(connection).local)
    label = context.Input(run).local.read_text().strip()
    if not LABEL.fullmatch(label):
        raise ValueError(f"run label [{label}] may hold only letters, digits, dots, dashes and underscores")
    folder, out = context.Input(dataset), context.Output(receipt)
    root = Path(settings["ARCHIVE"])
    prepare_host(context, Path(settings["PGPASSFILE"]), folder.external, root, label)

    passfile = context.Mount(src=settings["PGPASSFILE"], dst=PASSFILE)
    exports = {k: v for k, v in settings.items() if k in LIBPQ} | {"PGPASSFILE": str(passfile)}
    cmd = ["python -m geoquery.load_postgis", f"--dataset {folder.container}", f"--run-code {label}",
           f"--site-code {shlex.quote(settings['SITE_CODE'])}", f"--receipt {out.container}",
           f"--uri-base {shlex.quote(root.as_uri())}"]
    context.ExecWithEnv(env=image, cmd=" ".join(cmd), binds=[passfile], exports=exports)
    return ExecutionResult(manifest=[{receipt: out.local}], success=out.local.exists())


TransformInstance(
    protocol=protocol, model=model, group_by=table,
    # The receipt only says what one load wrote; a cached one would skip the load.
    cacheable=False,
    # A cluster's compute nodes often cannot reach an outside server.
    labels=["local"],
    resources=Resources(cpus=1, memory=Size.GB(4), duration=Duration(hours=2)),
)
