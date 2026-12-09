import argparse
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--tables", type=Path, nargs="+")
p.add_argument("--out-dir", type=Path)
a = p.parse_args()
a.out_dir.mkdir()
merged = "\n".join(t.read_text() for t in a.tables)
for name in ["observations_long.parquet", "features_wide.parquet", "coverage.csv", "gaps.csv"]:
    (a.out_dir / name).write_text(merged)
