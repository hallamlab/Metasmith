.. role:: python(code)
    :language: python

My first worker
############################################################

This tutorial will demonstrate the minimal steps for using Metasmith.
As an example, we will perform pangenome analysis on three E. coli genomes
identified by their NCBI assembly accessions.

The Jupyter notebook for this tutorial can be obtained by:

.. code-block:: bash
    :caption: Terminal

    $ msm get tutorials/my_first_agent.ipynb

Prerequisites
============================================================

- `Metasmith is installed <../setup/install.html>`_ along with either Docker or Apptainer, since we will be deploying a worker locally
- `A tutorial workspace has been setup for Jupyter notebooks <../setup/tutorials.html>`_

1 - Deploy a worker
============================================================

Workers, in this context, perform complex tasks on the user's behalf.
To spawn a worker, Metasmith creates then deploys the worker to a home directory in which it will live.
For this tutorial, the worker will live locally (on the same machine that Metasmith is installed on). 

.. tip::

    More on `deploying workers <../setup/deployment.html>`_, including to remote machines

Metasmith outsources the steps that compose an overall analysis
pipeline to external software tools. To ensure that these tools can be reliably executed by a worker, 
self-contained software environments called "containers" are used. A container runtime downloads and manages
the lifetime of these containers. 

Metasmith can use the following container runtimes:

- :python:`DOCKER`
- :python:`APPTAINER`

Let's create a worker, :python:`worker`, and give it a home in the current workspace under :python:`msm_home`.
We will instruct it to manage containers with :python:`DOCKER`.

.. code-block:: python
    :linenos:

    agent_home = Source.FromLocal(WORKSPACE/"msm_home")
    worker = Agent(
        home = agent_home,
        runtime=Runtime.DOCKER,
    )

    worker.Deploy()

2 - Register inputs
============================================================

Pangenome analysis compares a panel of genomes at the level of genes.
Three E. coli genomes are the input, each identified by its NCBI assembly
accession.

Metasmith accepts inputs as files or values. Each input becomes a typed
:python:`DataInstance` in a managed folder called a :python:`DataInstanceLibrary`.
The :python:`DataType` of an input says how it can be used. Each contract names a
:python:`DataType` for each of its inputs, so any :python:`DataInstance` of that
type can feed it. The types let Metasmith find the tools that can consume your inputs.

The inputs form a small tree. One :python:`pangenome::pangenome` value groups the
genomes. Each genome has a :python:`ncbi::genome_name` under the group, and its
:python:`ncbi::assembly_accession` sits under the name. The planner follows these
parent links: the pangenome step takes every genome under one group, and
:python:`getNcbiAssembly` fetches each accession into a genome named after its parent.

Register the inputs with the worker, then build them into an input library.
:python:`PoolGivens` collects the declarations. :python:`Value` writes a small
document on the worker and returns its name, which later declarations take as a
parent. :python:`Build` gives each input a fixed identity and writes the library.
The same inputs get the same identities every time, so re-running this cell
reuses the results of earlier runs.

.. code-block:: python
    :linenos:

    accessions = {
        "DH10b":  "GCF_000019425.1",
        "K12":    "GCF_000005845.2",
        "EPI300": "GCF_049667475.1",
    }

    givens = worker.PoolGivens()
    group = givens.Value("pangenome.json", {"logistics": "pangenome"}, "pangenome::pangenome")
    for name, accession in accessions.items():
        genome = givens.Value(f"{name}_name", name, "ncbi::genome_name", parents=[group])
        givens.Value(f"{name}_accession", accession, "ncbi::assembly_accession", parents=[genome])

    inputs = givens.Build(
        WORKSPACE/"3pangenome.xgdb",
        type_library_paths=[MLIB/f"data_types/{n}.yml" for n in ["ncbi", "sequences", "pangenome"]],
    )

.. caution::

    Give each input a flat name, such as :python:`DH10b_name`. A name with a
    slash makes a folder, which clashes with a file of the same name.

.. note::

    The concrete subtype :python:`ncbi::assembly_accession` is required here.
    The more general :python:`ncbi::accession` is abstract and does not match
    :python:`getNcbiAssembly`'s contract.

    To start from a local :python:`.gbk` file instead, declare it with
    :python:`givens.Add(local_path, "sequences::gbk", name="DH10b_gbk", parents=[genome])`.
    When an input already satisfies a downstream contract, the planner schedules
    no fetch for it. Use accessions for all genomes, or local files for all genomes.

.. tip::

    More on `DataTypes, DataInstances, and DataInstanceLibraries <../usage/data.html>`_

3 - Generate workflow
============================================================

Since computational steps transform input :python:`DataInstances` into output :python:`DataInstances`,
they are called :python:`TransformInstances` and are organized into special :python:`DataInstanceLibraries`
called a :python:`TransformInstanceLibrary`. :python:`TransformInstances` can be chained into workflows by
matching the :python:`DataType` of the upstream output to the :python:`DataType` of the downstream input.
The protocol of a :python:`TransformInstance` is called a :python:`Transform` and it may appear multiple times
within a workflow.

When given a :python:`DataInstanceLibrary` of inputs, a :python:`TransformInstanceLibrary` of
available tools, and target :python:`DataTypes`, the worker can generate a workflow to produce
:python:`DataInstances` that match the target :python:`DataTypes`, as long as a solution exists.
Here, we request that targets of the type :python:`pangenome::heatmap` be produced.

.. code-block:: python
    :linenos:

    resources = [
        DataInstanceLibrary.Load(MLIB/f"resources/{n}")
        for n in ["env", "lib"]
    ]

    transforms = [
        TransformInstanceLibrary.Load(MLIB/f"transforms/{n}")
        for n in ["logistics", "pangenome"]
    ]

    targets = TargetBuilder()
    targets.Add("pangenome::heatmap")

    task = worker.GenerateWorkflow(
        # divide the inputs into samples
        # we want all targets to be produced from each sample
        samples=inputs.AsSamples("ncbi::assembly_accession"),
        resources=resources,    # these are available for each sample, but need not be used
        transforms=transforms,
        targets=targets,
    )

.. tip::

    More on `Contracts and contract libraries <../usage/transforms.html>`_

To plan different targets for different inputs in one workflow, give each group of inputs its
own case. :python:`Plan` hands every case to the solver at once and merges the steps the cases
share. Here the short-read samples get the short-read targets and the long-read samples get
their own.

.. code-block:: python
    :linenos:

    from metasmith.python_api import Plan, Spec

    task = Plan(
        [
            Spec(input_library=inputs, name="short_reads", sample_type="sequences::read_metadata",
                 input_paths=["short_1_metadata.json"], target_types=short_targets),
            Spec(input_library=inputs, name="long_reads", sample_type="sequences::read_metadata",
                 input_paths=["long_1_metadata.json"], target_types=long_targets),
        ],
        transform_libraries=transforms,
        resource_libraries=resources,
    )

Each :python:`task` has a code name or :python:`key` composed of case sensitive letters and numbers that is calculated from the inputs
and workflow steps. A :python:`task` contains all the context required to execute a workflow.

.. code-block:: python
    :linenos:

    print(f'this workflow is called [{len(task.GetKey())}]')

The steps of the workflow can be rendered as a directed acyclic graph (DAG) or more commonly known as a flowchart.
A DAG is a specific type of flowchart that has 2 properties:

- "directed" indicates that for any two connected steps, data always flows from one to the other and never in reverse.
- "acyclic" promises an implicit ording of steps such that once a step is performed, it will never be needed again.

Let's take a look at the DAG for this generated workflow.

.. code-block:: python
    :linenos:

    print(f'generated plan has [{len(task.plan.steps)}] steps')

    workflow_diagram_path = f"{task.GetKey()}.dag.svg"
    task.plan.RenderDAG(workflow_diagram_path)
    print(f'diagram at [{workflow_diagram_path}]')

    ipynbButtonLink(f"{workflow_diagram_path}", text="view workflow diagram")

.. figure:: /_static/dag_pangenome.svg
   :align: center
   :width: 70%
   :alt: the generated pangenome workflow

.. important::

    Notice how the :python:`ncbi::assembly_accession` inputs are automatically "transformed" into :python:`sequences::gbk` files
    by :python:`getNcbiAssembly` to satisfy the input requirements of the pangenome analysis tool :python:`ppanggolin`.
    All data types (shown in boxes) are valid as inputs or targets. Try different targets:

    .. code-block:: python
        :linenos:

        targets = TargetBuilder()
        targets.Add("pangenome::ppanggolin_matrix")
        
        # or
        targets = TargetBuilder()
        targets.Add("sequences::orfs")

    Beware that there may not be a valid path for certain combinations of inputs and outputs, such as from
    :python:`sequences::gbk` to :python:`sequences::orfs`.

.. tip

    .. More on `generating workflows <../usage/workflow_generation.html>`_

4 - Execute workflow
============================================================

To execute the workflow, it must first be staged to the worker's home.
This involves sending over the inputs, contract protocols, and translated nextflow workflow definition.

.. code-block:: python
    :linenos:

    worker.StageWorkflow(task, on_exist="clear")

Since the worker home is local, you can view the results directly in the panel on the left.

.. code-block::

    metasmith_ws/
    └──msm_home/
        ├── lib/
        ├── relay/
        ├── runs/
        │   └── ... # look for the tasks's key
        └── msm

A nextflow configuration is generated just before a run is triggered.
We will use the "local" preset and lower the memory requirement to 2GB for all steps.
The default resource estimates are liberal, but we know our task will only need to work with three genomes.

.. code-block:: python
    :linenos:

    worker.RunWorkflow(
        task,
        config_file=worker.GetNxfConfigPresets()["local"],
        resource_overrides={
            "all": Resources(
                memory=Size.GB(2),
            )
        }
    )

.. tip::

    More on `configuration <../usage/nextflow.html>`_
    
    - `Contracts and contract libraries <../usage/transforms.html>`_
    - `generating workflows <../usage/workflow_generation.html>`_

.. note::

    Multiple runs can be triggered, but nextflow will fail if consecutive runs are triggered too soon.

Wait for the run to finish. :python:`WaitForWorkflow` polls the worker until the
run completes or fails, and returns its status and the tail of its log.

.. code-block:: python
    :linenos:

    worker.WaitForWorkflow(task)

Once a task is running, the main log output can be viewed like so:

.. code-block:: python
    :linenos:

    worker.CheckWorkflow(task)

.. note::

    The logs of the latest run will be shown by default. Older logs can be selected.
    The following selects the first run, regardless of how many there are in total.

    .. code-block:: python
        :linenos:

        worker.CheckWorkflow(task, run=1)


5 - Receive outputs
============================================================

We can ask for the location of a task from the worker and use it to load
the produced :python:`DataInstanceLibrary` that contains the workflow's outputs.

.. code-block:: python
    :linenos:

    results_path = worker.GetResultSource(task).GetPath()
    results = DataInstanceLibrary.Load(results_path)

Once loaded, we can iterate through the results to find the heatmap since there should only be one
output. We also make links to the main report files.

.. code-block:: python
    :linenos:

    ipynbButtonLink(results_path/"_metadata/logs.latest/nxf_report.html")
    ipynbButtonLink(results_path/"_metadata/logs.latest/nxf_timeline.html")

    for path, type_name, endpoint in results.Iterate():
        if path.is_absolute(): continue # inputs have absolute paths
        ipynbButtonLink(results_path/path, f'view {type_name} {path.name}')

Next steps
============================================================

Other tutorials are available in the section panel on the left.
