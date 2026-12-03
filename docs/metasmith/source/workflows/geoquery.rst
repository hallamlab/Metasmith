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

Tutorials
============================================================

- :doc:`../tutorials/geoquery` runs this template from Python, step by step.
- :doc:`../tutorials/geoquery_gui` runs it from the web GUI.
