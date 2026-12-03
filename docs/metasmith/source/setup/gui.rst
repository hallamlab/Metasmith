Web GUI
############################################################

The web GUI runs a workflow from a shipped template without writing Python. It covers the same
steps as the notebook API: ssh host, worker, data, plan, run and results.

Start it from an empty workspace folder. On first start it copies the tutorials and the standard
library into that folder, so start it from the same folder each time.

.. code-block:: console
    :caption: Terminal

    $ mkdir -p metasmith_ws
    $ cd metasmith_ws
    $ msm gui

The page opens at http://127.0.0.1:8090. It binds to the loopback interface only. Run
``msm gui --help`` for the port, the host and the project folder.

The **Tutorials** tab lists the tours. Each tour shows where to click and moves on when you do.
Start with the pangenome tour, then follow :doc:`../tutorials/geoquery_gui`.

A plan with a step that needs a GPU says so in the stage and run panel until the worker's ``gpus``
param or the preset lists the site's GPUs, as in :doc:`deployment`. Read
:doc:`../workflows/_index` for what each shipped template does.

The **collect results** button on a finished run copies its results into the run's ``outputs``
folder under the workspace. The results panel shows that folder. The button runs ``metasmith
workflow collect`` and leaves out the run's ``references/`` folder, which holds the outputs of
steps that read no sample, such as built reference databases. To copy them too, or to collect to
another destination, run ``metasmith workflow collect`` with ``--include-references`` or
``--dest``, as in :doc:`../agentic/lifecycle_recipes`.
