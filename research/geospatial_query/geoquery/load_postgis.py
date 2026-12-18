"""Load one finished geoquery dataset into PostGIS.

The tables must exist already (postgis_tables.sql). The whole run is one transaction: it loads
fully or not at all. Loading the same dataset under the same run code again adds nothing. The load
stops and saves nothing when the database already holds

  - other values under this run code
  - other files under this run code
  - one of this run's file addresses under another run code
  - another shape under one of the AOI names

  python -m geoquery.load_postgis --dataset dataset --run-code <run name> --site-code <site> \
      --receipt load_receipt.json

The connection comes from the standard variables PGHOST, PGPORT, PGDATABASE, PGUSER and
PGPASSFILE. The password is never an argument, so it stays out of logs.

What is read:
  aois/aois.geojson                    -> site, area
  integrated/observations_long.parquet -> dataset, metric, metric_value
  rasters/**/link.json and its files   -> file_asset, raster_tile (skipped if there is no rasters/)

Every kept file gets a row in file_asset. Pixels go to raster_tile from the original bands only,
so the stacked copies are not stored twice. With --no-pixels only the file rows are written, and a
later load without it adds the pixels.

Needs pandas, pyarrow, rasterio and the psql program.
"""
import argparse
import base64
import hashlib
import json
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd
import rasterio

TILE = 256  # raster tiles are at most 256 x 256 pixels
COLUMNS = ["aoi", "query_time", "source", "time", "feature", "class", "value", "value_num", "SI_unit", "item"]


def q(value):
    """A value as an SQL literal: text in quotes, None or empty as NULL."""
    if value is None or value == "":
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def same_sql(given, what):
    """Stops the load when the view `stored` and the table `given` do not hold the same rows."""
    return f"""
DO $$ DECLARE n bigint; BEGIN
  SELECT count(*) INTO n FROM ((TABLE stored EXCEPT TABLE {given}) UNION ALL (TABLE {given} EXCEPT TABLE stored)) x;
  IF n > 0 THEN
    RAISE EXCEPTION 'this run code is already stored with other {what} (% differences)', n USING HINT = 'Use a new run code.';
  END IF;
END $$;
DROP VIEW stored;
"""


def areas_sql(features, site):
    """The AOIs, from the features of aois.geojson."""
    rows = ",\n".join(f"({q(f['properties']['aoi_id'])}, {q(json.dumps(f['geometry']))})" for f in features)
    return f"""
INSERT INTO site (site_code) VALUES ({q(site)}) ON CONFLICT (site_code) DO NOTHING;
CREATE TEMP TABLE run_area ON COMMIT DROP AS
SELECT NULL::integer AS area_id, s.site_id, v.code AS area_code,
       ST_Multi(ST_CollectionExtract(ST_Force2D(ST_SetSRID(ST_GeomFromGeoJSON(v.shape), 4326)), 3)) AS geom
FROM (VALUES {rows}) v(code, shape), site s WHERE s.site_code = {q(site)};
INSERT INTO area (site_id, area_code, geom) SELECT site_id, area_code, geom FROM run_area
ON CONFLICT ON CONSTRAINT area_key DO NOTHING;
UPDATE run_area r SET area_id = a.area_id FROM area a WHERE (a.site_id, a.area_code) = (r.site_id, r.area_code);
DO $$ DECLARE names text; BEGIN
  SELECT string_agg(r.area_code, ', ') INTO names FROM run_area r JOIN area a USING (area_id)
  WHERE NOT ST_Equals(a.geom, r.geom);  -- points in another order are the same shape
  IF names IS NOT NULL THEN
    RAISE EXCEPTION 'already stored with another shape: AOI %', names USING HINT = 'Give the AOI a new name or use another site code.';
  END IF;
END $$;
"""


def values_sql(dataset, run):
    """Every value of the long table, through a temporary table."""
    table = pd.read_parquet(dataset / "integrated" / "observations_long.parquet")[COLUMNS]
    empty = table["value"].isna() & table["value_num"].isna()
    if empty.any():
        print(f"left out {empty.sum()} rows with no value: "
              + ", ".join(sorted(set(table.source[empty] + "/" + table.feature[empty]))), file=sys.stderr)
        table = table[~empty].copy()
    # Shortest exact text of each number, so the database keeps what geoquery computed
    table["value_num"] = [None if pd.isna(v) else repr(float(v)) for v in table["value_num"]]
    columns = ", ".join(f'"{c}" text' for c in COLUMNS)
    text = table.to_csv(index=False, lineterminator="\n")
    # psql ends COPY at such a line even inside quotes, and would run what follows as commands
    if re.search(r"^\\\.\r?$", text, re.M):
        sys.exit("a value holds a line with only a backslash and a dot, which psql cannot copy")
    return f"""
CREATE TEMP TABLE v_in ({columns}) ON COMMIT DROP;
COPY v_in FROM STDIN WITH (FORMAT csv, HEADER true);
{text}\\.

CREATE TEMP TABLE v ON COMMIT DROP AS
SELECT a.area_id, i.source, i.query_time, i.time AS data_time, i.item, i.feature, i.class, i."SI_unit" AS unit,
       i.value_num::numeric AS value_num, CASE WHEN i.value_num IS NULL THEN i.value END AS value_text
FROM v_in i LEFT JOIN run_area a ON a.area_code = i.aoi;
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM v WHERE area_id IS NULL) THEN
    RAISE EXCEPTION 'observations_long has an AOI that is not in aois.geojson';
  END IF;
END $$;

INSERT INTO dataset (dataset_type, source_name, area_id, run_code, query_time, data_time, item)
SELECT DISTINCT 'geoquery_source'::dataset_type, source, area_id, {q(run)}, query_time, data_time, item FROM v
ON CONFLICT ON CONSTRAINT dataset_key DO NOTHING;

INSERT INTO metric (metric_name, class_name, unit) SELECT DISTINCT feature, class, unit FROM v
ON CONFLICT ON CONSTRAINT metric_key DO NOTHING;

INSERT INTO metric_value (dataset_id, metric_id, value_num, value_text)
SELECT d.dataset_id, m.metric_id, v.value_num, v.value_text
FROM v
JOIN dataset d ON d.dataset_type = 'geoquery_source' AND d.run_code = {q(run)} AND d.source_name = v.source
  AND d.area_id = v.area_id AND d.query_time IS NOT DISTINCT FROM v.query_time AND d.item IS NOT DISTINCT FROM v.item
JOIN metric m ON m.metric_name = v.feature AND m.class_name IS NOT DISTINCT FROM v.class
  AND m.unit IS NOT DISTINCT FROM v.unit
ON CONFLICT ON CONSTRAINT metric_value_key DO NOTHING;

CREATE TEMP VIEW stored AS
SELECT d.area_id, d.source_name, d.query_time, d.data_time, d.item, m.metric_name, m.class_name, m.unit, x.value_num, x.value_text
FROM metric_value x JOIN dataset d USING (dataset_id) JOIN metric m USING (metric_id) WHERE d.run_code = {q(run)};
{same_sql("v", "values")}
CREATE TEMP TABLE run_file (uri text, role text, size_bytes bigint, checksum text) ON COMMIT DROP;
"""


def md5(path):
    with open(path, "rb") as f:
        return "md5:" + hashlib.file_digest(f, "md5").hexdigest()


def srid_sql(tif):
    """(SQL that registers the projection if needed, SQL expression for its number)."""
    with rasterio.open(tif) as src:
        crs = src.crs
    if not crs:
        sys.exit(f"{tif} has no projection")
    if crs.to_epsg():
        return "", str(crs.to_epsg())
    # No standard number (MODIS, for example): add the projection once, under a local number
    wkt = q(crs.to_wkt())
    return f"""
INSERT INTO spatial_ref_sys (srid, srtext, proj4text)
SELECT coalesce(max(srid), 990000) + 1, {wkt}, {q(crs.to_proj4())} FROM spatial_ref_sys WHERE srid BETWEEN 990001 AND 998999
HAVING NOT EXISTS (SELECT 1 FROM spatial_ref_sys WHERE srtext = {wkt});
""", f"(SELECT min(srid) FROM spatial_ref_sys WHERE srtext = {wkt})"


def scene_sql(link_path, dataset, run, uri_base, pixels, aois):
    """One kept scene: its file rows, then the pixels of its original bands, one band at a time."""
    link = json.loads(link_path.read_text(encoding="utf-8"))
    aoi, times = q(link["aoi_id"]), ", ".join(q(t) for t in link["query_times"])
    same = f"""d.dataset_type = 'geoquery_source' AND d.run_code = {q(run)} AND d.source_name = {q(link["source"])}
  AND d.query_time IN ({times}) AND d.area_id = (SELECT area_id FROM run_area WHERE area_code = {aoi})"""
    if link["aoi_id"] not in aois:
        sys.exit(f"{link_path} is for an AOI that is not in aois.geojson")
    yield f"""
-- A scene whose source gave no metrics still gets a dataset, so its images are kept
INSERT INTO dataset (dataset_type, source_name, area_id, run_code, query_time, data_time, item)
SELECT 'geoquery_source', {q(link["source"])}, area_id, {q(run)}, {q(link["query_times"][0])}, {q(link["data_time"])}, {q(link["item"])}
FROM run_area WHERE area_code = {aoi} AND NOT EXISTS (SELECT 1 FROM dataset d WHERE {same});
"""
    files = {p: f"{uri_base}/{p.relative_to(dataset).as_posix()}" for p in sorted(link_path.parent.iterdir()) if p.is_file()}
    rows = ",\n".join(f"({q(uri)}, '{'data' if p.suffix == '.tif' else 'metadata'}', {p.stat().st_size}, '{md5(p)}')"
                      for p, uri in files.items())
    # A source with one edition answers several query times: its files link to the first dataset
    yield f"""
WITH added AS (INSERT INTO run_file VALUES {rows} RETURNING *)
INSERT INTO file_asset (dataset_id, role, uri, size_bytes, checksum)
SELECT (SELECT min(d.dataset_id) FROM dataset d WHERE {same}), role::file_role, uri, size_bytes, checksum FROM added
ON CONFLICT (uri) DO NOTHING;
"""
    if not pixels:
        return
    for name in sorted(link["images"].values()):
        path = link_path.parent / name
        register, srid = srid_sql(path)
        yield f"""{register}
INSERT INTO raster_tile (file_id, rast)
SELECT f.file_id, ST_Tile(ST_FromGDALRaster(decode('{base64.b64encode(path.read_bytes()).decode()}', 'base64'), {srid}), {TILE}, {TILE})
FROM file_asset f WHERE f.uri = {q(files[path])} AND NOT EXISTS (SELECT 1 FROM raster_tile t WHERE t.file_id = f.file_id);
"""


def files_check_sql(run):
    """Stops the load when the stored files of this run are not exactly the files just read."""
    return f"""
CREATE TEMP VIEW foreign_file AS
SELECT d.run_code FROM run_file JOIN file_asset f USING (uri) JOIN dataset d USING (dataset_id) WHERE d.run_code <> {q(run)};
DO $$ DECLARE other text; BEGIN
  SELECT min(run_code) INTO other FROM foreign_file;
  IF other IS NOT NULL THEN
    RAISE EXCEPTION 'a file address of this run already belongs to run %', other;
  END IF;
END $$;
DROP VIEW foreign_file;
CREATE TEMP VIEW stored AS
SELECT f.uri::text, f.role::text, f.size_bytes, f.checksum::text
FROM file_asset f JOIN dataset d USING (dataset_id) WHERE d.run_code = {q(run)};
{same_sql("run_file", "files")}"""


def counts_sql(run):
    """What the database now holds for this run, as one line of JSON."""
    return f"""
WITH d AS (SELECT dataset_id, area_id FROM dataset WHERE run_code = {q(run)}),
     f AS (SELECT file_id FROM file_asset JOIN d USING (dataset_id)),
     t AS (SELECT file_id FROM raster_tile JOIN f USING (file_id))
SELECT json_build_object(
  'run_code', {q(run)},
  'areas', (SELECT count(DISTINCT area_id) FROM d), 'datasets', (SELECT count(*) FROM d),
  'values', (SELECT count(*) FROM metric_value JOIN d USING (dataset_id)), 'files', (SELECT count(*) FROM f),
  'images', (SELECT count(DISTINCT file_id) FROM t), 'raster_tiles', (SELECT count(*) FROM t));
"""


def main():
    p = argparse.ArgumentParser(description="Load one finished geoquery dataset into PostGIS.")
    p.add_argument("--dataset", required=True, type=Path, help="the published dataset folder")
    p.add_argument("--run-code", required=True, help="name of the run; keeps runs apart")
    p.add_argument("--site-code", required=True, help="name of the group these AOIs belong to")
    p.add_argument("--uri-base", help="folder that holds, or will hold, the dataset as <run code>/ (default: the dataset's path now)")
    p.add_argument("--no-pixels", action="store_true", help="write the file rows only; a later load can add the pixels")
    p.add_argument("--receipt", type=Path, help="write the counts to this JSON file")
    p.add_argument("--psql", default="psql", help="command that starts psql")
    a = p.parse_args()

    dataset = a.dataset.resolve()
    uri_base = f"{a.uri_base.rstrip('/')}/{a.run_code}" if a.uri_base else dataset.as_uri()
    features = json.loads((dataset / "aois" / "aois.geojson").read_text(encoding="utf-8"))["features"]
    if not features:
        sys.exit("aois.geojson has no AOIs")
    aois = {f["properties"]["aoi_id"] for f in features}

    def statements():
        # One explicit transaction. If this script stops half way, COMMIT is never sent.
        yield "BEGIN;\n" + areas_sql(features, a.site_code)
        yield values_sql(dataset, a.run_code)
        for link_path in sorted((dataset / "rasters").rglob("link.json")):
            yield from scene_sql(link_path, dataset, a.run_code, uri_base, not a.no_pixels, aois)
        yield files_check_sql(a.run_code)
        yield counts_sql(a.run_code) + "COMMIT;\n"

    cmd = shlex.split(a.psql) + ["-X", "-w", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1"]
    with tempfile.TemporaryFile("w+", encoding="utf-8") as out, tempfile.TemporaryFile("w+", encoding="utf-8") as err:
        psql = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=out, stderr=err, text=True, encoding="utf-8")
        try:
            for sql in statements():  # one image in memory at a time
                psql.stdin.write(sql)
            psql.stdin.close()
        except BrokenPipeError:
            pass  # psql stopped at an error, reported below
        failed = psql.wait() != 0
        out.seek(0), err.seek(0)
        if failed:
            sys.exit(f"load failed, nothing was saved:\n{err.read().strip()}")
        receipt = out.read().strip()
    print(receipt)
    if a.receipt:
        a.receipt.write_text(receipt + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
