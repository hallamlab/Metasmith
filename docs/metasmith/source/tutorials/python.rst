.. role:: python(code)
    :language: python

Python basics
############################################################

The tutorials are Jupyter notebooks, and everything in them also works as plain :python:`.py`
scripts. This page covers what a script does differently: waiting for a run to finish, and starting from a
template instead of building inputs by hand. It also shows how to run a template from the terminal
and keep it in Git.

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
2. Find the template with :python:`Template.Discover`.
3. Call :python:`Template.Run` with your files by type. It registers them on the worker, plans,
   stages, runs and waits. An input that the template does not name is refused, with a list of what
   the template takes.

.. code-block:: python
    :linenos:

    from pathlib import Path
    from metasmith.python_api import Agent, Runtime, Source, Template
    from metasmith.gui.stdlib import clone_stdlib

    root = Path(clone_stdlib(work)["path"])
    (template,) = [t for t in Template.Discover(root) if t.name == "my_template"]

    worker = Agent(home=Source.FromLocal(work/"msm_home"), runtime=Runtime.DOCKER)
    worker.Deploy()
    result = template.Run(worker, {"my_types::reads": my_file}, values={"my_types::run_label": "run 1"})
    print(result["status"], result["results"])

:python:`result` is what :python:`WaitForWorkflow` returns, plus ``steps`` and ``results``, the path
of the results on the worker. For several samples, build an input library and pass it as
:python:`library=` in place of the files. To look at the plan before you run it, call
:python:`template.Fill(worker, files).Plan()`.

The :doc:`geoquery` tutorial does each of these steps by hand on a real template.

.. _running-a-template-from-the-terminal:

Running a template from the terminal
============================================================

``msm template run`` does the same without a script. It takes a template folder or the name of a
shipped template, and a worker that you deployed before.

.. code-block:: console
    :caption: Terminal

    $ msm template run geoquery_from_aoi_table \
        -i geoquery::aoi_table=aois.kml \
        --agent-home ./msm_home

Give each input as ``-i TYPE=PATH``, or as ``--value TYPE=TEXT`` when it is a short text. Use
``-d LIBRARY`` for an input library with several samples. A template with several inputs of one type
in separate cases, such as ``engcyc_metagenomics``, runs from the GUI or from Python.

.. _keeping-a-template-in-git:

Keeping a template in Git
============================================================

A template is a folder, so you can keep it in your own repository. Commit both of its files:

- ``spec.yml`` is the template: its inputs, its targets and the libraries it uses. Edit this one.
- ``cached_solve.yml`` is the plan Metasmith found for it. Metasmith writes it. Do not edit it.

A run checks the saved plan and then uses it, so the same steps run on each machine. Metasmith
solves again when the saved plan no longer fits, for example after you change a target or a
contract it uses changes. It then updates the file, and ``git diff`` shows which steps changed. The
check covers how the steps connect. It does not cover the tools inside them.

.. code-block:: console
    :caption: Terminal

    $ msm template solve ./my_template            # check the saved plan, or solve and save it
    $ msm template solve ./my_template --fresh    # solve again, for example after an upgrade

Both commands take ``--library`` when the template uses a library of your own.
