"""Keep the images a source's metrics come from, as the source gives them.

An adapter names the scene with keep(), and fetch.py --images downloads them with save() once the
metrics are written. For each AOI, query time, source and scene:

  <source>/<aoi_id>/<query time>/<scene id>/
      <asset>.tif          one file per asset (band), full detail, pixel values unchanged
      source_item.json     the source's own STAC record, byte for byte
      product-metadata.xml Sentinel-2 only: holds the offset needed for true reflectance
      granule-metadata.xml Sentinel-2 only: holds the viewing angle of each band
      link.json            which source, AOI and query time the files belong to
      stack_<size>.tif     ready-to-use copy: bands of one pixel size in one file (see stack.py)
      <name>.json          a STAC item for each stack and each single band

The only change to an image is the cut to the AOI's bounding box, rounded out to whole pixels.
Keeping an image never changes or fails a metric: a file that cannot be read is listed in
link.json under not_saved.
"""
import json
import math
import re
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path

import rasterio
from rasterio.warp import transform_bounds
from rasterio.windows import Window, from_bounds

from .stack import stack_scene

SCENES = {}  # (source, AOI, query times) -> the scene behind the metrics

# The assets to keep per source: every band, and the cloud or quality mask
ASSETS = {
    "sentinel2_l2a": ["B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B09", "B11", "B12", "SCL"],
    "landsat_c2l2_st": ["coastal", "blue", "green", "red", "nir08", "swir16", "swir22", "lwir11",
                        "qa_pixel", "qa_radsat"],
    "sentinel1_rtc": ["vv", "vh"],
    "cop_dem_glo30": ["data"],
    "mrdem_30": ["dtm"],
}
DOCUMENTS = {"sentinel2_l2a": {"product-metadata": "product-metadata.xml",
                               "granule-metadata": "granule-metadata.xml"}}


def safe(text):
    """Text as a folder name: '2021-07-15 ± 45 days' -> '2021-07-15_45_days'."""
    return re.sub(r"[^A-Za-z0-9.-]+", "_", str(text)).strip("_")


def save_window(url, bbox, out):
    """Copy the part of a raster under bbox: same pixel size, type, projection and values."""
    with rasterio.open(url) as src:
        w = from_bounds(*transform_bounds("EPSG:4326", src.crs, *bbox, densify_pts=21), transform=src.transform)
        x0, y0 = max(0, math.floor(w.col_off)), max(0, math.floor(w.row_off))
        x1 = min(src.width, math.ceil(w.col_off + w.width))
        y1 = min(src.height, math.ceil(w.row_off + w.height))
        if x1 <= x0 or y1 <= y0:
            raise LookupError("AOI does not intersect raster footprint")
        window = Window(x0, y0, x1 - x0, y1 - y0)
        pixels = src.read(window=window)
        profile = dict(driver="GTiff", width=x1 - x0, height=y1 - y0, count=src.count, dtype=src.dtypes[0],
                       crs=src.crs, transform=src.window_transform(window), nodata=src.nodata, compress="deflate")
        with rasterio.open(out, "w", **profile) as dst:
            dst.update_tags(**src.tags())
            dst.descriptions, dst.scales, dst.offsets = src.descriptions, src.scales, src.offsets
            dst.write(pixels)


def query_times(aoi):
    return [aoi["moment"].text] if "moment" in aoi else [m.text for m in aoi["moments"]]


def keep(source, item, aoi):
    """Mark the scene `item` that the metrics of `source` for this AOI and query time came from."""
    SCENES[source, aoi["aoi_id"], *query_times(aoi)] = (source, item, aoi)


def save(out, nwork, seconds):
    """Download every marked scene into `out`. A scene not finished after `seconds` is left out."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    partial = out.with_name(out.name + ".partial")  # a scene moves to `out` only when it is complete
    ex = ThreadPoolExecutor(nwork)
    jobs = {ex.submit(_save, *scene, partial, out): scene for scene in list(SCENES.values())}
    late = wait(jobs, timeout=seconds).not_done
    ex.shutdown(wait=False, cancel_futures=True)
    for job, (source, _, aoi) in jobs.items():
        why = "out of time" if job in late else type(job.exception()).__name__ if job.exception() else None
        if why:
            print(f"images of {source} for {aoi['aoi_id']} were not kept: {why}", flush=True)


def _save(source, item, aoi, partial, out):
    from . import pipeline as P

    times = query_times(aoi)
    place = Path(source) / aoi["aoi_id"] / safe(times[0]) / safe(item.id)
    folder = partial / place
    folder.mkdir(parents=True, exist_ok=True)
    saved, not_saved = {}, {}

    def attempt(name, file, job):
        for last in (False, True):  # one retry
            try:
                job(folder / file)
                saved[name] = file
                return
            except Exception as e:
                (folder / file).unlink(missing_ok=True)
                if last:
                    # no addresses in the reason: a signed address holds an access token
                    not_saved[name] = f"{type(e).__name__}: " + re.sub(r"\S*(https?://|\?)\S*", "<address>", str(e))[:160]

    def url(asset):
        href = item.assets[asset].href
        return P.pc_sign(href) if ".blob.core.windows.net/" in href else href

    def fetch(address, out):
        r = P.S.get(address, timeout=60)
        r.raise_for_status()
        out.write_bytes(r.content)

    attempt("source_item", "source_item.json", lambda out: fetch(item.get_self_href(), out))
    for name, file in DOCUMENTS.get(source, {}).items():
        attempt(name, file, lambda out: fetch(url(name), out))
    with rasterio.Env(**P.GDAL_ENV, GDAL_HTTP_TIMEOUT="60"):
        for name in ASSETS[source]:
            attempt(name, f"{name}.tif", lambda out: save_window(url(name), aoi["bbox"], out))

    documents = {k: v for k, v in saved.items() if not v.endswith(".tif")}
    images = {k: v for k, v in saved.items() if v.endswith(".tif")}
    (folder / "link.json").write_text(json.dumps(
        {"source": source, "aoi_id": aoi["aoi_id"], "query_times": times, "item": item.id, "data_time": P._span(item),
         "images": images, "documents": documents, "not_saved": not_saved}, indent=1, ensure_ascii=False), encoding="utf-8")
    try:
        stack_scene(folder)
    except Exception as e:  # the originals are safe; the copies can be made again from them
        print(f"no stack for {folder}: {type(e).__name__}: {e}", flush=True)
    (out / place).parent.mkdir(parents=True, exist_ok=True)
    folder.rename(out / place)
