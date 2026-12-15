-- Tables for geoquery results. PostgreSQL 15 or later with PostGIS 3.
-- Run once in an empty database, as its owner:
--   psql -v ON_ERROR_STOP=1 -d <database> -f postgis_tables.sql

BEGIN;
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS postgis_raster;

-- Let PostGIS read GeoTIFF data sent by the loader. Takes effect for new connections.
DO $$ BEGIN
  EXECUTE format('ALTER DATABASE %I SET postgis.gdal_enabled_drivers = %L', current_database(), 'GTiff');
END $$;

CREATE TYPE dataset_type AS ENUM ('geoquery_source', 'raster');
CREATE TYPE file_role AS ENUM ('data', 'metadata');

-- A group of areas
CREATE TABLE site (
  site_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  site_code varchar NOT NULL UNIQUE,
  site_name varchar
);

-- One AOI
CREATE TABLE area (
  area_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  site_id integer NOT NULL REFERENCES site,
  area_code varchar NOT NULL,                  -- aoi_id
  geom geometry(MultiPolygon, 4326) NOT NULL,
  CONSTRAINT area_key UNIQUE (site_id, area_code)
);

-- One source's answer for one AOI and query time, in one run
CREATE TABLE dataset (
  dataset_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  dataset_type dataset_type NOT NULL,
  source_name varchar NOT NULL,
  area_id integer REFERENCES area,
  run_code varchar,
  query_time varchar,
  data_time varchar,                           -- date of the data, as the source gives it
  item varchar,                                -- scene, tile or record the values come from
  CONSTRAINT dataset_key UNIQUE NULLS NOT DISTINCT
    (dataset_type, source_name, area_id, run_code, query_time, item)
);

-- What was measured
CREATE TABLE metric (
  metric_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  metric_name varchar NOT NULL,                -- feature
  class_name varchar,                          -- class, for a metric given per category
  unit varchar,
  CONSTRAINT metric_key UNIQUE NULLS NOT DISTINCT (metric_name, class_name, unit)
);

-- One value of one metric in one dataset: a number or a text, never both
CREATE TABLE metric_value (
  metric_value_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  dataset_id integer NOT NULL REFERENCES dataset,
  metric_id integer NOT NULL REFERENCES metric,
  value_num numeric,
  value_text text,
  CONSTRAINT metric_value_key UNIQUE (dataset_id, metric_id),
  CONSTRAINT metric_value_one_value CHECK ((value_num IS NULL) <> (value_text IS NULL))
);

-- One kept file. It stays on disk; this row says where it is.
CREATE TABLE file_asset (
  file_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  dataset_id integer NOT NULL REFERENCES dataset,
  role file_role NOT NULL,
  uri varchar NOT NULL UNIQUE,
  size_bytes bigint,
  checksum varchar
);

-- The pixels of a file, as tiles of up to 256 x 256 with all bands
CREATE TABLE raster_tile (
  raster_tile_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  file_id integer NOT NULL REFERENCES file_asset,
  rast raster NOT NULL,
  CONSTRAINT raster_tile_srid_known CHECK (ST_SRID(rast) > 0)
);

CREATE INDEX ON area USING gist (geom);
CREATE INDEX ON raster_tile USING gist (ST_ConvexHull(rast));
COMMIT;
