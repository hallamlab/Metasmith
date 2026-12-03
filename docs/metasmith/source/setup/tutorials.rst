.. role:: python(code)
    :language: python

Tutorials with Jupyter
############################################################

Setup
============================================================

Each tutorial is a Jupyter notebook. Run it in your own Jupyter.
It is advisable to first create a workspace folder, since the tutorials write their resources
to the current working directory.

.. code-block:: console
    :caption: Terminal

    $ mkdir -p metasmith_ws
    $ cd metasmith_ws
    $ python -c "from metasmith.gui.stdlib import bootstrap_project; bootstrap_project('.')"

This copies the tutorials into ``example_resources/tutorials`` and the standard library of
bioinformatics tools into ``MetasmithLibraries``, compiled. :python:`msm gui` makes the same
copy when it starts. Then open ``example_resources/tutorials/my_first_agent.ipynb`` in Jupyter.

Jupyter notebooks
============================================================

The first cell of the Jupyter notebook loads the required elements from the Metasmith API for the tutorial.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    from pathlib import Path
    from metasmith.python_api import Agent, Runtime
    from metasmith.python_api import DataTypeLibrary, DataInstanceLibrary, TransformInstanceLibrary
    from metasmith.python_api import Source, Logistics
    from metasmith.python_api import TargetBuilder, Resources, Size, Duration
    from metasmith.python_api import ipynbButtonLink

We create some variables to reduce ambiguity for important paths. 
If using the packaged Jupyter lab environment, the workspace is 2 folders up since we are in :python:`example_resources/tutorials`.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    WORKSPACE = Path("../../").resolve()
    WORKSPACE

Otherwise, we can just specify the current working directory.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    # or
    WORKSPACE = Path("./")
    WORKSPACE

We also specify the path to the standard library copy.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    MLIB = WORKSPACE/"MetasmithLibraries"

Autocomplete
------------------------------------------------------------

Autocomplete is configured within Jupyter lab with the :python:`TAB` key.

.. code-block:: python
    :caption: example
    :linenos:

    agent_home = Source.FromLocal(WORKSPACE/"msm_home")
    worker = Agent(
        home = agent_home,
        runtime=Runtime.DOCKER,
    )

    worker.Gen

.. figure:: ../_static/autocomplete.png
   :align: center
   :width: 100%
   :alt: an example of autocomplete

Finding files
------------------------------------------------------------

A convience tool is provided to display buttons that link to files at a given path.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    # create a new file
    hello_world_file = WORKSPACE/"hello_world.txt"
    with open(hello_world_file, "w") as f:
        f.write("hello world!")

    # show button
    ipynbButtonLink(url=hello_world_file, text="go to hello world")

With the file open, we can right click, then select "Show in File Browser" to find file in the
file browser panel on the left.

.. figure:: ../_static/show_in_file_browser.png
   :align: center
   :width: 70%
   :alt: context menu with "show in file browser"

   The context menu with "show in file browser"

.. note::

    `Official documentation for Jupyter can be found here <https://docs.jupyter.org/en/latest/>`_

Next Steps
============================================================

.. button-link:: ../tutorials/my_first_agent.html
    :color: primary

    **My first worker**
