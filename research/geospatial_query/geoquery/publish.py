"""Assemble one run's products into the dataset folder: one CSV per source, the integrated tables, gaps and a README."""
import argparse
import hashlib
import json
import re
import shutil
from datetime import date
from pathlib import Path

import pandas as pd

from geoquery.aggregate import versions

HERE = Path(__file__).parent
DICTIONARIES = ("feature_descriptions.csv", "class_descriptions.csv")
GAP_REASONS = pd.DataFrame([
    ("not-attempted", "not_applicable",
     "The source does not cover this AOI, for example a US-only source and a Canadian AOI. "
     "geoquery did not query it."),
    ("unavailable", "no_hits",
     "The source answered but holds no data for this AOI, for example no station or no image tile nearby."),
    ("unavailable", "no_data_at_time",
     "The source holds data for this AOI, but none at the asked query time. The detail names the "
     "time range the source covers. geoquery substitutes nothing nearer."),
    ("unavailable", "failed",
     "The source did not answer: it needs a login, its address is gone, or it timed out. "
     "A later run can succeed."),
], columns=["state", "reason", "description"])
# Caveats a reader of one source's table needs and the data cannot show.
_GHS = (
    "GHSL epochs come every five years. An epoch after the release year (2023) is the release's own "
    "projection, not an observation.")
NOTES = {"phac_wastewater": (
    "`phac_wastewater` loads are SARS-CoV-2 N2 gene copies/mL, the unit PHAC's own dashboard puts on "
    "this series (\"Viral load (copies/mL)\"). PHAC applies the same label to solid-fraction samples, "
    "which are often measured per gram."),
    "s2_signature_v1": (
    "`s2_signature_v1` standardises every year's scenes against reference statistics computed on 2024 "
    "scenes."),
    "ghs_pop_r2023a": _GHS, "ghs_smod_r2023a": _GHS}


def _sha256(p: Path) -> str:
    with open(p, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def ledger_row(out: Path, rel: str, stem: str, product: str, source: str) -> dict:
    dst = out / rel
    return dict(path=rel, stem=stem, product=product, source=source, bytes=dst.stat().st_size, sha256=_sha256(dst))


def publish(aoi_table: Path, aois: Path, tables: list[Path], integrated: dict[str, Path], gaps_csv: Path,
            out: Path, name: str, image: str, produced: date):
    out.mkdir(parents=True, exist_ok=True)
    ledger = []

    def record(rel: str, stem: str, product: str, source: str):
        assert (out / rel).stat().st_size > 0, f"zero-byte output {rel}"
        ledger.append(ledger_row(out, rel, stem, product, source))

    def put(src: Path, rel: str, stem: str, product: str):
        (out / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, out / rel)
        record(rel, stem, product, src.name)

    put(aoi_table, f"aois/{aoi_table.name}", name, "aoi_table")
    put(aois, "aois/aois.geojson", name, "aois")
    norm = json.loads(aois.read_text())["features"]
    pd.DataFrame([f["properties"] for f in norm]).to_csv(out / "aois.csv", index=False)
    record("aois.csv", name, "aois", aois.name)

    found, written, frames = {}, [], []
    for t in tables:
        d = pd.read_csv(t, dtype=str)
        frames.append(d)
        src = d.source.iloc[0]
        family = re.sub(r"[^a-z0-9]+", "_", d.family.iloc[0].lower()).strip("_")
        found[src] = int((d.status == "found").sum())
        if found[src]:
            written.append(f"{family}/{src}.csv")
            put(t, written[-1], src, src)
    for product, f in integrated.items():
        put(f, f"integrated/{product}{f.suffix}", name, product)

    gaps = pd.read_csv(gaps_csv, dtype=str)
    (out / "_logs").mkdir(exist_ok=True)
    gaps[["aoi", "query_time", "source", "state", "reason", "detail"]].to_csv(out / "_logs" / "gaps.csv", index=False)
    record("_logs/gaps.csv", name, "gaps", gaps_csv.name)
    GAP_REASONS.to_csv(out / "_logs" / "gaps_descriptions.csv", index=False)
    record("_logs/gaps_descriptions.csv", name, "gaps", "publish.py")
    versions(pd.concat(frames, ignore_index=True)).to_csv(out / "_logs" / "versions.csv", index=False)
    record("_logs/versions.csv", name, "versions", "publish.py")
    for d in DICTIONARIES:
        put(HERE / d, d, name, "dictionary")

    empty = sorted(s for s, n in found.items() if n == 0)
    counts = gaps.reason.value_counts()
    readme = [
        f"# {name}",
        "",
        f"Geospatial features for {len(norm)} areas of interest (AOIs) from {len(found)} public data sources. "
        f"geoquery produced it on {produced} with image `{image}`.",
        "",
        "Start with `integrated/features_wide.parquet` for one row per AOI and query time, or open a source's CSV below.",
        "",
        "## Files",
        "",
        "- `aois.csv`: the AOIs, one row each. `aois/` holds the AOI file as delivered and as normalised "
        "(GeoJSON, EPSG:4326).",
        "- `<family>/<source>.csv`: one table per source that found data, grouped by feature family.",
        "- `integrated/observations_long.parquet`: every value, one row each.",
        "- `integrated/features_wide.parquet`: one row per AOI and query time, one column per feature, named `feature[class]` "
        "for a classed feature. Values are text. A `<column>_unit` column follows any column whose unit "
        "differs between AOIs.",
        "- `integrated/coverage.csv`: one row per AOI and query time, one column per source: `found`, `unavailable` or "
        "`not-attempted`.",
        "- `_logs/gaps.csv`: every AOI, query time and source with no data. `state` is its cell in `coverage.csv`, `reason` "
        "says why and `detail` is the source's own message. `_logs/gaps_descriptions.csv` explains each reason.",
        "- `_logs/versions.csv`: per source, the query times asked, the data times returned, and the release "
        "and address read.",
        "- `feature_descriptions.csv`: per feature, the upstream field it is read from, what geoquery does to it, "
        "and the source's own definition quoted verbatim with its URL, or blank with the reason. "
        "`class_descriptions.csv`: the same for each class value.",
        "- `_logs/ledger.csv`: size and sha256 of every file.",
        "",
        "## Columns in the source tables",
        "",
        "- `aoi`, `source`, `feature`: what was measured, where, and by which source.",
        "- `query_time`: the moment asked, as written in the AOI's `time` property, or `now`.",
        "- `class`: the source's own category name for a feature reported per category, blank otherwise.",
        "- `value`: the value as text. `value_num`: the same value as a number, blank when it is not one.",
        "- `SI_unit`: the unit of that row's value, blank for categories, names and flags.",
        "- `family`, `observation_type`: the feature family and how the source observes (satellite, survey, "
        "station and so on).",
        "- `time`: the date of the data. `licence`: the source's licence. `native_res_m`: the source's "
        "resolution in metres, or `vector`.",
        "- `release`, `item`, `url`: the source edition, the item read (tile, file or record) and the address "
        "queried.",
        "- `status`, `reason`: `found`, or why the source has no data for that AOI.",
        "",
        "Each AOI asks about the moments in its `time` property, or now when it has none. A source that dates "
        "its data answers each moment from the moment's window. A moment with no `±` and no partial date "
        "takes the source's own default window, ending at the moment. A source with an edition per period "
        "takes the edition the window overlaps, nearest the moment, and `no_data_at_time` when none does. "
        "A source with one edition answers every moment with it. Raster reads cap at 320 pixels a side, so a "
        "large AOI reads coarser than the source's native resolution.",
        "",
        "## Gaps",
        "",
        *[f"- `{r.state}` / `{r.reason}` ({counts.get(r.reason, 0)}): {r.description}"
          for r in GAP_REASONS.itertuples()],
        "",
        *[f"{NOTES[s]}\n" for s in sorted(NOTES) if found.get(s)],
        "## Tables",
        "",
        *[f"- `{p}`" for p in sorted(written)],
        "",
        f"Sources with no data for any AOI ({len(empty)}): {', '.join(empty) or 'none'}.",
        "",
    ]
    (out / "README.md").write_text("\n".join(readme))
    record("README.md", name, "readme", "publish.py")
    pd.DataFrame(ledger).to_csv(out / "_logs" / "ledger.csv", index=False)
    return dict(tables=len(written), empty=len(empty), gaps=len(gaps))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--aoi-table", type=Path, required=True)
    ap.add_argument("--aois", type=Path, required=True)
    ap.add_argument("--tables", type=Path, nargs="+", required=True)
    ap.add_argument("--observations-long", type=Path, required=True)
    ap.add_argument("--features-wide", type=Path, required=True)
    ap.add_argument("--coverage", type=Path, required=True)
    ap.add_argument("--gaps", type=Path, required=True)
    ap.add_argument("--image", required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    integrated = {"observations_long": a.observations_long, "features_wide": a.features_wide,
                  "coverage": a.coverage}
    name = a.aoi_table.stem
    print(publish(a.aoi_table, a.aois, sorted(a.tables), integrated, a.gaps, a.out, name, a.image, date.today()))


if __name__ == "__main__":
    main()
