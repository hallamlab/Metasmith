.. role:: python(code)
    :language: python

Python basics
############################################################

The tutorials are Jupyter notebooks, and everything in them also works as plain :python:`.py`
scripts. This page covers the two things a script does differently: waiting for a run to finish,
and starting from a shipped template instead of building inputs by hand.

Waiting for workflow completion
============================================================

:python:`Agent.RunWorkflow` launches Nextflow in the background on the worker and returns at once.
In a notebook you run the next cell when the log settles. In a script the next line runs
immediately, so a call such as :python:`GetResultSource` finds no results yet. Call
:python:`Agent.WaitForWorkflow` between the two.

.. code-block:: python
    :linenos:

    worker.RunWorkflow(task)
    result = worker.WaitForWorkflow(task, timeout_s=4 * 3600, poll_s=10)
    if result["status"] != "completed":
        raise SystemExit("\n".join(result["tail"]))
    results = DataInstanceLibrary.Load(worker.GetResultSource(task).GetPath())

:python:`result["status"]` is ``completed``, ``failed``, ``errored``, ``timeout`` or ``missing``.
:python:`result["tail"]` holds the last lines of the run's log. It works for local and remote workers.

.. _running-a-shipped-template:

Running a shipped template
============================================================

A template is the GUI's unit of work: a sample type, the targets and a frozen input library.
The installed package carries the standard library and its templates uncompiled. Copy them into
a writable folder first, the same copy ``msm gui`` makes.

1. Copy and compile the library with :python:`clone_stdlib`. It returns the path of
   ``MetasmithLibraries`` under the folder you give, and skips the copy when one exists.
2. Find the template with :python:`Template.Discover`. A template holds one or more cases, each
   with a sample type and its targets.
3. Register your files and values with :python:`Agent.PoolGivens`, then build them into an input
   library.
4. Plan with :python:`Plan`: the template's case on your input library, and the template's
   contract and resource libraries.
5. Stage, run and wait as above.

.. code-block:: python
    :linenos:

    import dataclasses
    from pathlib import Path
    from metasmith.python_api import Agent, Plan, Runtime, Source, Template
    from metasmith.gui.stdlib import clone_stdlib

    root = Path(clone_stdlib(work)["path"])
    (template,) = [t for t in Template.Discover(root) if t.name == "my_template"]
    (case,) = template.cases

    worker = Agent(home=Source.FromLocal(work/"msm_home"), runtime=Runtime.DOCKER)
    worker.Deploy()
    givens = worker.PoolGivens()
    givens.Add(my_file, case.sample_type, name="sample_1")
    inputs = givens.Build(work/"inputs.xgdb", type_library_paths=[root/"data_types"/"my_types.yml"])

    task = Plan([dataclasses.replace(case, input_library=inputs)],
                template.transform_libraries, template.resource_libraries)
    assert task.ok, task.plan.dropped_targets

The :doc:`geoquery` tutorial walks through this pattern on a real template.
