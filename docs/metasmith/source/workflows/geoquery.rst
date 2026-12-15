Geospatial query
############################################################

The ``geoquery_from_aoi_table`` template collects geospatial features for a table of areas of
interest (AOIs) from 73 public open-data sources. Pick it in the GUI, or load its spec from
``src/metasmith_libraries/templates/geoquery_from_aoi_table/spec.yml``.

- Give one AOI table, a KML or GeoJSON file of named polygons. Every AOI in the table is queried
  against every source.
- Give an AOI an optional ``time`` property to ask about past moments. Separate several moments
  with ``;``. A moment is an ISO date or datetime with an optional accuracy, for example
  ``2019-07-15 ± 45 days`` or ``2016; 2021``. The unit is hours, days, weeks, months or years.
  A partial date with no ``±``, such as ``2019`` or ``2019-07``, spans its own period. A blank
  ``time`` means now. A malformed value stops the run at the first step and names the AOI.
- A source that dates its data answers each moment from the moment's window. A moment with no
  accuracy takes the source's own default window, ending at the moment. A source with no data for
  a moment records the gap ``no_data_at_time`` and substitutes nothing nearer.
- Each source runs as its own ``fetch_<source>`` lane, which fetches every AOI in one batch. The
  ``observations_long`` and ``dataset`` targets name the lanes as their set. Remove a source from
  both sets to skip it.
- The run produces a dataset folder under ``results/geoquery-dataset/``. Its README is titled
  after the AOI table. It holds one table per source, a long and a wide table of every observation, an AOI and query time by
  source coverage matrix, a gap table, a versions table that gives the edition and address each
  source read, the feature and class dictionaries, and a README.
- Each gap row gives the AOI and source pair's state, the same word as in the coverage matrix, and
  a finer reason.
- A measure the source reports per category, such as a land-cover fraction, has one row per
  category, with the source's own category name in the ``class`` column.
- A source that needs a login, has moved or times out is recorded as a gap, not a failure. The run
  completes with the sources that answered.

The steps run in the ``quay.io/hallamlab/geoquery`` image, so the worker needs the Docker or
Apptainer runtime. The ``local`` Nextflow preset runs 4 steps at once. Wall time depends mostly on
how fast the host starts containers, because each fetch lane starts about three.

Load the results into PostGIS
============================================================

The ``geoquery_to_postgis`` template makes the same dataset, adds the images behind five of the
sources, and loads everything into a PostGIS database that already runs. It has 78 steps. Give
three files, the last two with the AOI table as their parent:

- ``geoquery::aoi_table``: the AOI table, as above.
- ``geoquery::postgis_connection``: where to load, one ``KEY=VALUE`` per line.
- ``geoquery::run_label``: one line that names this run in the database. Use letters, digits, dots,
  dashes and underscores.

Prepare the database once. It needs PostgreSQL 15 or later and PostGIS 3.

1. Create the tables in an empty database, as its owner. The file is
   ``research/geospatial_query/geoquery/postgis_tables.sql`` in the Metasmith repository.

   .. code-block:: console

       $ psql -v ON_ERROR_STOP=1 -d <database> -f postgis_tables.sql

2. Make a login for the load. It needs only these rights.

   .. code-block:: sql

       GRANT SELECT, INSERT ON site, area, dataset, metric, metric_value, file_asset,
         raster_tile, spatial_ref_sys TO <login>;

3. Write the password to a PostgreSQL password file on the machine that runs the worker. Run
   ``chmod 600`` on it. The line is ``<host>:<port>:<database>:<login>:<password>``.

4. Write the connection file. It names the password file and never holds the password.

   .. code-block:: text

       PGHOST=db.example.org
       PGPORT=5432
       PGDATABASE=geo
       PGUSER=<login>
       PGPASSFILE=/home/me/.pgpass
       SITE_CODE=my_site
       ARCHIVE=/data/geoquery_archive

``SITE_CODE`` groups the AOIs in the database. ``ARCHIVE`` is a folder on the worker's machine. The load
copies the dataset to ``<ARCHIVE>/<run label>/``, and the database stores the address of each image file
there, so keep that folder. Both paths are absolute. ``PGPORT`` and ``PGSSLMODE`` are optional. On
macOS, ``localhost`` in a step is Docker's virtual machine and not your Mac. Give the Mac's network
address for a database on the same machine.

Build the inputs as in the `tutorial <../tutorials/geoquery.html>`_, with the two extra files:

.. code-block:: python

    table = givens.Add(aois, case.sample_type, name=f"{aois.stem}/aoi_table")
    givens.Add(Path("connection.txt").resolve(), "geoquery::postgis_connection",
               name=f"{aois.stem}/connection.txt", parents=[table])
    givens.Add(Path("run_label.txt").resolve(), "geoquery::run_label",
               name=f"{aois.stem}/run_label.txt", parents=[table])

What the load stores:

- Every AOI shape and every metric value.
- The images the metrics of ``sentinel2_l2a``, ``landsat_c2l2_st``, ``sentinel1_rtc``, ``cop_dem_glo30`` and
  ``mrdem_30`` come from, cut to the AOI's bounding box. Each is linked to the dataset that holds its
  metrics. The files are also in the published dataset, under ``rasters/``.
- A receipt of the row counts, under ``results/geoquery-load_receipt/``.

The load is one transaction. It saves everything or nothing.

- The load runs on every launch. The same dataset under the same label adds no rows.
- A new label adds a second complete copy. With the same AOIs and sources, a new label loads the
  dataset Metasmith already cached. It does not fetch the sources again.

A load that cannot finish marks the run failed and leaves the database as it was. The step's log
gives the reason:

.. list-table::
   :header-rows: 1

   * - Message
     - What to do
   * - ``PGPASSFILE is not a file on this host``
     - Correct the path in the connection file.
   * - ``password authentication failed`` or ``connection refused``
     - Correct the password file or the address, then launch again.
   * - ``the archive already holds a different dataset under this run label``, or ``this run code is
       already stored with other values`` or ``other files``
     - The label belongs to an earlier run with different results. Use a new label.
   * - ``already stored with another shape``
     - An AOI of this name has another outline in the database. Rename the AOI or use another
       ``SITE_CODE``. The load never redraws a stored AOI.
   * - ``a file address of this run already belongs to run``
     - Another label stored files at this address. Use a new label.

An image that a source does not deliver is missing from the dataset and does not fail the run.

Tutorials
============================================================

- :doc:`../tutorials/geoquery` runs this template from Python, step by step.
- :doc:`../tutorials/geoquery_gui` runs it from the web GUI.
