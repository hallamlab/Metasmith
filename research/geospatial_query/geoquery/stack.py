"""Ready-to-use copies of one kept scene, made only from the files already in its folder.

  python -m geoquery.stack <scene folder> [<scene folder> ...]

Bands with the same pixel grid and the same conversion are stacked in one file, stack_<size>.tif.
Nothing is resampled or reprojected and pixel values are not changed: the numbers that turn them
into physical units (reflectance, kelvin) are set as the file's scale and offset, so a reader
that applies them gets reflectance. Each stack, and each band with no partner, gets a STAC item
(JSON). Cloud and quality masks stay separate files.
"""
import hashlib
import json
import math
import re
import sys
from pathlib import Path

import rasterio
from rasterio.warp import transform_bounds

S2_BANDS = ["B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B09", "B10", "B11", "B12"]  # by bandId
MASKS = {"SCL", "qa_pixel", "qa_radsat"}
LEVEL = {"sentinel2_l2a": "L2A", "landsat_c2l2_st": "L2"}  # surface reflectance products


def s2_boa_offsets(xml):
    """{band: BOA_ADD_OFFSET in DN} from the Sentinel-2 product metadata."""
    band = {i: f"B{int(b[1:]):02d}" if b[1:].isdigit() else b
            for i, b in re.findall(r'bandId="(\d+)" physicalBand="(B\w+)"', xml)}
    return {band[i]: int(v) for i, v in re.findall(r'<BOA_ADD_OFFSET band_id="(\d+)">(-?\d+)<', xml)}


def s2_conversion(xml):
    """{band: (scale, offset)} from the Sentinel-2 product metadata. No offset before baseline 04.00."""
    quantum = float(re.search(r"<BOA_QUANTIFICATION_VALUE[^>]*>([\d.]+)<", xml).group(1))
    offset = s2_boa_offsets(xml)
    return {b: (1 / quantum, offset.get(b, 0) / quantum) for b in S2_BANDS}


def s2_empty(xml):
    """The number that marks empty pixels. The image files do not declare it, the metadata does."""
    found = re.search(r"<SPECIAL_VALUE_TEXT>NODATA</SPECIAL_VALUE_TEXT>\s*<SPECIAL_VALUE_INDEX>(\d+)<", xml)
    return float(found.group(1)) if found else None


def s2_viewing(xml, bands):
    """Mean viewing angles of these bands, in degrees. The file gives the angle at the ground;
    the angle at the satellite (off nadir) follows from its height of 786 km."""
    angles = re.findall(r'<Mean_Viewing_Incidence_Angle bandId="(\d+)">\s*<ZENITH_ANGLE[^>]*>([\d.]+)<', xml)
    found = [float(a) for i, a in angles if S2_BANDS[int(i)] in bands]
    if not found:
        return {}
    ground = sum(found) / len(found)
    off_nadir = math.degrees(math.asin(6371 / (6371 + 786) * math.sin(math.radians(ground))))
    return {"view:incidence_angle": round(ground, 2), "view:off_nadir": round(off_nadir, 2)}


def pixel_size(src):
    """Pixel size as a short name: 10m, or 1arcsec for a grid in degrees."""
    if src.crs.is_geographic:
        return f"{round(src.res[0] * 3600, 2):g}arcsec"
    return f"{round(src.res[0], 2):g}m"


def stack_scene(folder):
    folder = Path(folder)
    link = json.loads((folder / "link.json").read_text(encoding="utf-8"))
    record = json.loads((folder / "source_item.json").read_text(encoding="utf-8"))
    assets, about = record["assets"], record["properties"]
    if "s2:mean_solar_zenith" in about:  # Sentinel-2 gives the sun angles under its own names
        about = {**about, "view:sun_elevation": round(90 - about["s2:mean_solar_zenith"], 3),
                 "view:sun_azimuth": about.get("s2:mean_solar_azimuth")}
    conversion, empty = {}, None
    if link["source"] == "sentinel2_l2a":
        xml = (folder / "product-metadata.xml").read_text(encoding="utf-8")
        conversion, empty = s2_conversion(xml), s2_empty(xml)

    groups = {}  # bands that share a grid, a type and a conversion
    for name, file in link["images"].items():
        if name in MASKS:
            continue
        declared = (assets[name].get("raster:bands") or [{}])[0]
        scale, offset = conversion.get(name, (declared.get("scale", 1.0), declared.get("offset", 0.0)))
        with rasterio.open(folder / file) as src:
            key = (src.crs.to_wkt(), tuple(src.transform), src.shape, src.dtypes[0],
                   empty if src.nodata is None else src.nodata, scale, offset)
            groups.setdefault(key, []).append((name, file, pixel_size(src)))

    made = []
    for (wkt, transform, shape, dtype, nodata, scale, offset), bands in groups.items():
        names = [b[0] for b in bands]
        if len(bands) == 1:
            file = bands[0][1]  # one band: no copy, only its STAC item
        else:
            file = f"stack_{bands[0][2]}.tif"
            assert file not in made, f"two stacks with the pixel size {bands[0][2]}"
            with rasterio.open(folder / bands[0][1]) as first:
                profile, tags = first.profile, first.tags()
            profile.update(count=len(bands), nodata=nodata, compress="deflate")
            with rasterio.open(folder / file, "w", **profile) as dst:
                dst.update_tags(**tags)
                dst.descriptions = names
                dst.scales, dst.offsets = [scale] * len(bands), [offset] * len(bands)
                for n, (_, band_file, _) in enumerate(bands, 1):
                    with rasterio.open(folder / band_file) as src:
                        dst.write(src.read(1), n)

        with rasterio.open(folder / file) as src:
            w, s, e, n = transform_bounds(src.crs, "EPSG:4326", *src.bounds)
            epsg, res = src.crs.to_epsg(), src.res[0]
        data = (folder / file).read_bytes()
        gsd = assets[names[0]].get("gsd") or about.get("gsd") or res
        properties = {k: about.get(k) for k in ("datetime", "start_datetime", "end_datetime", "platform", "eo:cloud_cover",
                                             "view:sun_elevation", "view:sun_azimuth", "view:off_nadir")
                      if about.get(k) is not None}
        properties = {"datetime": None, **properties, "gsd": gsd, "proj:epsg": epsg, "proj:shape": list(shape),
                      "proj:transform": list(transform)[:6]}
        viewing = folder / "granule-metadata.xml"
        if viewing.is_file():
            properties.update(s2_viewing(viewing.read_text(encoding="utf-8"), names))
        if link["source"] in LEVEL and "lwir11" not in names:
            properties["processing:level"] = LEVEL[link["source"]]
        item = {
            "type": "Feature", "stac_version": "1.0.0", "id": f"{record['id']}_{Path(file).stem}",
            "geometry": {"type": "Polygon", "coordinates": [[[w, s], [e, s], [e, n], [w, n], [w, s]]]},
            "bbox": [w, s, e, n], "properties": properties, "links": [],
            "assets": {"data": {
                "href": f"./{file}", "type": "image/tiff; application=geotiff", "roles": ["data"],
                "file:size": len(data), "file:checksum": "1220" + hashlib.sha256(data).hexdigest(),
                "eo:bands": [{"name": b, **(assets[b].get("eo:bands") or [{}])[0]} for b in names],
                "raster:bands": [{"data_type": dtype, "nodata": "nan" if nodata != nodata else nodata, "scale": scale, "offset": offset} for _ in names],
            }},
        }
        (folder / f"{Path(file).stem}.json").write_text(json.dumps(item, indent=1), encoding="utf-8")
        made.append(file)
    return made


if __name__ == "__main__":
    for scene in sys.argv[1:]:
        print(scene, stack_scene(scene))
