import argparse
from pathlib import Path

INPUTS = ["aoi-table", "aois", "observations-long", "features-wide", "coverage", "gaps"]
p = argparse.ArgumentParser()
for flag in INPUTS:
    p.add_argument(f"--{flag}", type=Path)
p.add_argument("--tables", type=Path, nargs="+")
p.add_argument("--image")
p.add_argument("--out", type=Path)
a = p.parse_args()
a.out.mkdir()
for src in [getattr(a, f.replace("-", "_")) for f in INPUTS] + a.tables:
    (a.out / src.name).write_bytes(src.read_bytes())
(a.out / "README.md").write_text(f"mock geoquery dataset from {a.image}\n")
