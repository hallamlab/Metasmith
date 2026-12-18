.. role:: python(code)
    :language: python

Geospatial query
############################################################

This tutorial runs a shipped template on your own file. The template is
``geoquery_from_aoi_table``. It takes a table of areas of interest (AOIs) and collects
geospatial features for each one from 73 public open-data sources. The result is a dataset
folder of CSV tables.

The earlier tutorials built inputs, contracts and targets by hand. A template packages those
choices: the sample type, the targets, and the contract and resource libraries. You supply only
the AOI table. The same template drives the GUI, and `the GUI tutorial <geoquery_gui.html>`_
runs this workflow step for step in the app.

The Jupyter notebook and the AOI table for this tutorial can be obtained by:

.. code-block:: bash
    :caption: Terminal

    $ msm get tutorials/geoquery.ipynb
    $ msm get tutorials/geoquery_aois.kml

Quickstart
============================================================

These four blocks take a machine with conda and Docker to a dataset. Paste each block into a
terminal. The rest of this page explains the same steps from Python.

1. Install metasmith into a new environment.

   .. code-block:: bash

       conda create -y -n msm_env -c conda-forge -c bioconda -c hallamlab metasmith
       conda activate msm_env

2. Make a folder and copy the example AOI table and the run script into it.

   .. code-block:: bash

       mkdir geoquery && cd geoquery
       msm get tutorials/geoquery_aois.kml
       msm get tutorials/geoquery_run.py

3. Run the template. Two AOIs take under an hour. The script prints the step count, the run's
   status and the dataset folder, which it links as ``./dataset``.

   .. code-block:: bash

       python geoquery_run.py geoquery_aois.kml

4. Read the coverage matrix and the dataset's README.

   .. code-block:: bash

       column -s, -t < dataset/integrated/coverage.csv | less -S
       less dataset/README.md

To query your own areas, give the script your own KML or GeoJSON file in step 3. Give each AOI a
``time`` property to ask about a past moment, as `step 1 <#get-the-aoi-table>`_ shows.

Prerequisites
============================================================

- You completed `My first worker <my_first_agent.html>`_ and `Custom contracts <custom_transforms.html>`_.
  This tutorial uses their terms without explaining them again: worker, givens, input library, plan, target.
- You read `Python basics <python.html>`_, which explains :python:`WaitForWorkflow`.
- Docker or Apptainer runs on this machine. Every geoquery step runs in the ``quay.io/hallamlab/geoquery`` image.
- The machine reaches the internet. Each source is fetched from its public address.

1 - Get the AOI table
============================================================

An AOI table is a KML or GeoJSON file of named polygons. The tutorial file
``geoquery_aois.kml`` holds two AOIs: ``mine_hvc_bc``, an open-pit mine in British Columbia,
and ``farm_sk_quarter``, a quarter section of farmland in Saskatchewan. Open it in any GIS tool
to see the polygons.

An AOI's optional ``time`` property names the moments the query asks about. ``farm_sk_quarter``
asks about ``2021-07-15 ± 45 days``, the 2021 growing season. ``mine_hvc_bc`` has no ``time``,
so it asks about now.

- A moment is an ISO date or datetime with an optional accuracy: ``± <n> <unit>``, where the unit
  is hours, days, weeks, months or years.
- A partial date with no ``±`` spans its own period: ``2019`` is that year and ``2019-07`` that
  month.
- Separate several moments with ``;``, for example ``2016; 2021``. Each moment gets its own row
  in the results.

A source that dates its data reads inside the moment's window. A moment with no accuracy, such as
now, takes the source's own default window, ending at the moment. A source with no data for a
moment records the gap ``no_data_at_time`` and substitutes nothing nearer.

To follow along in a notebook, copy the tutorials and the standard library into the current
folder, then open ``example_resources/tutorials/geoquery.ipynb`` in your own Jupyter:

.. code-block:: console
    :caption: Terminal

    $ python -c "from metasmith.gui.stdlib import bootstrap_project; bootstrap_project('.')"

Then set up the paths. The notebook runs in ``example_resources/tutorials``, beside the AOI table.

.. code-block:: python
    :linenos:

    import dataclasses
    from pathlib import Path

    from metasmith.gui.stdlib import clone_stdlib
    from metasmith.python_api import Agent, Plan, Runtime, Source, Template

    WORKSPACE = Path("../../").resolve()  # back twice since we are in example_resources/tutorials
    aois = Path("geoquery_aois.kml").resolve()

2 - Copy and compile the standard library
============================================================

The package carries the standard library and its templates uncompiled. :python:`clone_stdlib`
copies them into the workspace and compiles them, which takes a few seconds. It returns the path of
``MetasmithLibraries``. When the folder exists, for example because :python:`msm gui` made it,
it returns that path at once.

.. code-block:: python
    :linenos:

    MLIB = Path(clone_stdlib(WORKSPACE)["path"])

3 - Find the template and read its case
============================================================

:python:`Template.Discover` lists the templates in the library. A template holds one or more
cases. A case is what you planned by hand in the earlier tutorials: a sample type, a set of
targets and an input library. geoquery has one case.

.. code-block:: python
    :linenos:

    (template,) = [t for t in Template.Discover(MLIB) if t.name == "geoquery_from_aoi_table"]
    (case,) = template.cases

    print("sample type:", case.sample_type)
    for target in case.target_types:
        if isinstance(target, str):
            print("target:", target)
        else:
            print("target:", target["type"], "over", len(target["set"]["members"]), "sources")

.. code-block:: text
    :caption: Output

    sample type: geoquery::aoi_table
    target: geoquery::aois
    target: geoquery::observations_long over 73 sources
    target: geoquery::features_wide
    target: geoquery::coverage
    target: geoquery::gaps
    target: geoquery::dataset over 73 sources

The sample type is the one input you give. Two targets carry a **member set**. Each source is its
own contract, which fetches every AOI from that source and writes a
:python:`geoquery::source_table`. The aggregate and publish contracts take a variable number of
source tables, and the set names which ones. A target with a set asks for every member of the set,
so the plan holds one fetch step per member.

4 - Deploy a worker
============================================================

Deploy a local worker, as in My first worker. It runs each step in Docker.

.. code-block:: python
    :linenos:

    worker = Agent(
        home=Source.FromLocal(WORKSPACE/"msm_home"),
        runtime=Runtime.DOCKER,
    )
    worker.Deploy()

5 - Register the AOI table
============================================================

Register the AOI table as a given, then build the input library. The table is a file, so declare
it with :python:`Add` rather than :python:`Value`. Its type is the case's sample type.

The given's name becomes the dataset's name, which titles its README. Name it
``<file stem>/aoi_table``: the dataset from ``geoquery_aois.kml`` is then called ``geoquery_aois``.
The type library path tells the input library what :python:`geoquery::aoi_table` means.

.. code-block:: python
    :linenos:

    givens = worker.PoolGivens()
    givens.Add(aois, case.sample_type, name=f"{aois.stem}/aoi_table")
    inputs = givens.Build(
        WORKSPACE/"geoquery_inputs.xgdb",
        type_library_paths=[MLIB/"data_types/geoquery.yml"],
    )

6 - Plan
============================================================

:python:`Plan` solves the case on your input library with the template's contract and resource
libraries. :python:`dataclasses.replace` swaps your input library into the case and keeps
everything else the template chose. :python:`task.ok` is :python:`False` when a target has no route,
and :python:`task.plan.dropped_targets` says which.

.. code-block:: python
    :linenos:

    task = Plan(
        [dataclasses.replace(case, input_library=inputs)],
        template.transform_libraries,
        template.resource_libraries,
    )
    assert task.ok, task.plan.dropped_targets
    print(len(task.plan.steps), "steps")  # 76

The plan has 76 steps: one step that normalises the AOIs, 73 fetch steps, one aggregate step and
one publish step. Its DAG is too wide to read, so narrow the member set to see one lane's shape.
Replace the members of both set targets with three sources, and plan again:

.. code-block:: python
    :linenos:

    sources = [
        "geoquery::cop_dem_glo30_table",
        "geoquery::esa_worldcover_table",
        "geoquery::gbif_table",
    ]
    narrowed = [
        dict(t, set={**t["set"], "members": sources}) if isinstance(t, dict) else t
        for t in case.target_types
    ]
    small = Plan(
        [dataclasses.replace(case, input_library=inputs, target_types=narrowed)],
        template.transform_libraries,
        template.resource_libraries,
    )
    print(len(small.plan.steps), "steps")  # 6
    small.plan.RenderDAG(WORKSPACE/"geoquery_dag.svg")

.. figure:: /_static/dag_geoquery.svg
   :align: center
   :width: 50%
   :alt: the narrowed geoquery workflow

   The AOI table is normalised once. Each source fetches every AOI in one step. The aggregate
   and publish steps take every source table in the set.

Every one of the 73 lanes has this shape. To run fewer sources, run the narrowed plan instead.
The rest of this tutorial runs the full plan, :python:`task`.

.. tip::

    The member names are the types in ``MetasmithLibraries/data_types/geoquery.yml`` that extend
    :python:`geoquery::source_table`. The `geoquery reference <../workflows/geoquery.html>`_
    describes the template.

7 - Stage, run and wait
============================================================

Stage and run the workflow as in My first worker. :python:`queueSize` lets 16 steps run at
the same time. Most fetch steps wait on a remote server, so they overlap well even on a small
machine. :python:`WaitForWorkflow` returns when the run ends, as explained in Python basics.

.. code-block:: python
    :linenos:

    worker.StageWorkflow(task, on_exist="update")
    worker.RunWorkflow(task, params={"executor": {"queueSize": 16}})
    result = worker.WaitForWorkflow(task, timeout_s=3 * 3600, poll_s=10)
    print(result["status"])

Two AOIs take under an hour on a desktop. A few satellite sources take the longest. A source
that needs a login, has moved or times out is recorded as a gap, not a failure. The run completes
with the sources that answered.

8 - Read the results
============================================================

The run's results hold one folder per target type. The ``geoquery-dataset`` folder holds the one
dataset this run made.

.. code-block:: python
    :linenos:

    (dataset,) = (Path(worker.GetResultSource(task).GetPath())/"geoquery-dataset").iterdir()
    print((dataset/"README.md").read_text().splitlines()[0])  # # geoquery_aois
    print((dataset/"integrated/coverage.csv").read_text())

Start with these files. ``README.md`` in the folder lists the rest.

- ``integrated/coverage.csv`` has one row per AOI and query time and one column per source. Each cell is
  ``found``, ``unavailable`` or ``not-attempted``. A source that does not cover an AOI, such as a
  United States source for a Canadian AOI, is ``not-attempted``.
- ``<family>/<source>.csv`` is one table per source that found data. A source that found nothing
  for any AOI has no table, for example a Canadian dataset for an AOI outside Canada.
- ``_logs/gaps.csv`` gives the reason for each AOI, query time and source with no data.
- ``integrated/features_wide.parquet`` has one row per AOI and query time and one column per feature.
- ``_logs/versions.csv`` gives, per source, the query times asked and the data times returned.
- ``feature_descriptions.csv`` quotes each source's definition of its features, with a URL.

Run it again
============================================================

`Running a template from the terminal <python.html#running-a-template-from-the-terminal>`_ shows the same run as one
command or one Python call, and how to keep the template in your own Git repository.

Run it elsewhere
============================================================

The template and the code stay the same on a cluster. Deploy the worker there instead, as in
`Remote worker <remote_agent.html>`_, and pass that cluster's Nextflow configuration to
:python:`RunWorkflow`. `Deployment <../setup/deployment.html>`_ covers Slurm.
