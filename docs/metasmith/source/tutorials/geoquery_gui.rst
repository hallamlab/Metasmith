Geospatial query in the GUI
############################################################

This tutorial runs the ``geoquery_from_aoi_table`` template from the web GUI, with no Python.
It is the twin of the `Python geoquery tutorial <geoquery.html>`_: the same two areas of
interest (AOIs), the same template and the same results. This page starts the GUI. A tour inside
the app then shows each click.

Prerequisites
============================================================

- You completed the pangenome tour in the GUI, or `My first worker <my_first_agent.html>`_. The
  tour assumes you know the recipe, solve and run pages.
- A local worker is deployed, or Docker or Apptainer runs on this machine so you can deploy one.
- The machine reaches the internet. Each source is fetched from its public address.

Start the GUI
============================================================

Start the GUI from your workspace folder. On first start it copies the tutorial files and the
standard library into that folder. The tour reads the AOI table from
``example_resources/tutorials/geoquery_aois.kml`` there.

.. code-block:: console
    :caption: Terminal

    $ cd metasmith_ws
    $ msm gui

.. caution::

    A workspace made by an older version keeps its old ``example_resources`` folder, which has no
    AOI table. Run ``msm get tutorials/geoquery_aois.kml`` in ``metasmith_ws/example_resources/tutorials``
    to add it.

Open http://127.0.0.1:8090. Open the **Tutorials** tab, then start
**Geospatial features for your areas of interest**.

What the tour covers
============================================================

Each chapter of the tour matches steps of the Python tutorial.

#. **worker**: check that a deployed worker is listed. Python step 4.
#. **workflow**: start a workflow from the template, give it the AOI table and open a member
   set. Python steps 3 and 5.
#. **plan**: solve, then read the 76-step plan. Python step 6.
#. **run**: pick the worker, stage and run, and wait. Python step 7.
#. **results**: collect the results and open the coverage matrix. Python step 8.

The `Python tutorial <geoquery.html>`_ explains what each step does. The `geoquery reference
<../workflows/geoquery.html>`_ describes the template and its outputs.
