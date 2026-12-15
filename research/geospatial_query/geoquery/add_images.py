"""Copy a published dataset and add the images its metrics come from, under rasters/ and in the ledger."""
import argparse
import shutil
from pathlib import Path

import pandas as pd

from .publish import ledger_row

README = """# Images

`<source>/<aoi>/<query time>/<scene>/` holds the images the metrics come from, cut to the AOI's bounding box
and otherwise unchanged.

- `<band>.tif`: one original band or quality mask.
- `source_item.json`: the source's own record of the scene. `product-metadata.xml` and `granule-metadata.xml`
  come with Sentinel-2 scenes.
- `stack_<pixel size>.tif`: the bands of one pixel size in one file, with the same pixel values. The scale and
  offset in the file turn them into reflectance or kelvin. Each has a STAC item beside it.
- `link.json`: the source, AOI and query times the files belong to, and any band that could not be read.
"""


def add_images(dataset: Path, images: list[Path], out: Path):
    shutil.copytree(dataset, out)
    rasters = out / "rasters"
    rasters.mkdir()
    for folder in images:
        shutil.copytree(folder, rasters, dirs_exist_ok=True)
    (rasters / "README.md").write_text(README)

    ledger = pd.read_csv(out / "_logs" / "ledger.csv", dtype=str, keep_default_na=False)
    name = ledger.stem.iloc[0]
    added = [ledger_row(out, str(f.relative_to(out)), name, "image", f.name)
             for f in sorted(rasters.rglob("*")) if f.is_file()]
    pd.concat([ledger, pd.DataFrame(added)]).to_csv(out / "_logs" / "ledger.csv", index=False)
    return len(added)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dataset", type=Path, required=True)
    ap.add_argument("--images", type=Path, nargs="+", required=True, help="the --images folders of the fetch steps")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    print(add_images(a.dataset, a.images, a.out), "files added")


if __name__ == "__main__":
    main()
