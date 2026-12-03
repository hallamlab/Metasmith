.. raw:: html

    <style>
        /* since no sidebars on homepage, reset this to default */
        .bd-main .bd-content .bd-article-container {
            max-width: 60em;
        }
    </style>

.. role:: python(code)
    :language: python

Overview
############################################################

Metasmith provides a type system to describe bioinformatics data products
based on how it can be generated or consumed by computational tools.
This enables a solver to generate 
`Nextflow <https://www.nextflow.io/docs/latest/index.html>`_ workflows
from target types, given data, and available tools. Generated workflows
can then be executed directly or on remote machines using containerization.

.. button-link:: ./setup/install.html
    :color: primary

    **Install Metasmith**
    
Usage in 5 steps
============================================================

1 - Deploy a worker
-----------------------------------------------------------

A worker runs workflows on one machine. Metasmith deploys workers to the machines that execute
your workflows. Deployment is automated, so a remote machine needs no separate Metasmith install.

.. code-block:: python
    :linenos:

    worker = Agent(...)
    worker.Deploy()

2 - Register inputs
-----------------------------------------------------------

Metasmith uses a type system to model how data can be consumed by protocols. 
Inputs must be registered by assigning a type to them.

.. code-block:: python
    :linenos:

    inputs = DataInstanceLibrary(...) 
    inputs.AddItem(
        <file path>,
        <data type>,
    )

3 - Generate workflow
-----------------------------------------------------------

A contract describes a tool by the types it consumes and the types it produces. Given the inputs
and a set of contracts, the worker generates a workflow that chains contracts together to produce
the target types.

.. code-block:: python
    :linenos:

    task = worker.GenerateWorkflow(
        <inputs>,
        <transforms>,
        <targets>,
    )

.. tip::
    
    Browse the `standard library <workflows/_index.html>`_ of contracts.

4 - Execute workflow
-----------------------------------------------------------

Staging a workflow translates it into Nextflow's syntax and prepares default
configurations for various platforms. When ready, execution is delegated to Nextflow.

.. code-block:: python
    :linenos:

    worker.StageWorkflow(task)
    worker.RunWorkflow(task)
    worker.CheckWorkflow(task)

5 - Receive outputs
-----------------------------------------------------------

Produced outputs are presented as a structured data product, but exists as a simple folder
to maintain accessibility by both humans and machines.

.. code-block:: python
    :linenos:

    outputs = DataInstanceLibrary.LoadFrom(
        worker.GetResultSource(task),
        ...
    )

.. note::

    The docs follow the vocabulary of the Metasmith manuscript. The code keeps the older names
    until its rename ships: the Python class for a worker is ``Agent``, contract libraries live in
    ``transforms/`` folders, and the CLI groups are
    ``msm agent`` and ``msm transform``.

Documentation
############################################################

.. toctree::
    :maxdepth: 2
    
    setup/_index
    tutorials/_index
    usage/_index
    workflows/_index
    agentic/_index
