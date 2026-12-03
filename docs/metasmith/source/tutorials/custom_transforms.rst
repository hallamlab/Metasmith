.. role:: python(code)
    :language: python

Custom contracts
############################################################

This tutorial will demonstrate the integration of an external software tool, :python:`fastANI`, into the Metasmith
framework.

The Jupyter notebook for this tutorial can be obtained by:

.. code-block:: bash
    :caption: Terminal

    $ msm get tutorials/custom_transforms.ipynb

The completed fastANI contract can be obtained by:

.. code-block:: bash
    :caption: Terminal

    $ msm get transforms/fastani.py

Prerequisites
============================================================

- `Metasmith is installed <../setup/install.html>`_ along with either Docker or Apptainer, since we will be deploying a worker locally
- `A tutorial workspace has been setup for Jupyter notebooks <../setup/tutorials.html>`_
- You have completed the tutorial: `My first worker <my_first_agent.html>`_ since this will be a direct continuation

.. note::

    If you are following along outside of Jupyter (for example as plain Python
    scripts), set :python:`WORKSPACE = Path("./")` and
    :python:`MLIB = WORKSPACE/"MetasmithLibraries"` at the top of each script,
    and treat any :python:`ipynbButtonLink(...)` calls as illustrative — they
    are notebook helpers and can be skipped.

The shape of this tutorial
============================================================

A contract earns its keep by *connecting* existing contracts — turning two
disconnected halves of the type graph into a single chain that the solver
can plan over.

Upstream of fastANI, the standard library already provides
:python:`getNcbiAssembly` (in the :python:`logistics` contract library),
which fetches genomes from NCBI and produces :python:`sequences::assembly`.

Downstream of fastANI, we would like to visualise the all-vs-all comparison
as a *pairwise* heatmap — one cell per genome pair, color-coded by ANI.
There is no contract for that today either, so we will add a tiny
companion stub called :python:`ani_heatmap` that consumes
:python:`ani::table` and produces :python:`pangenome::heatmap`.

Today, :python:`sequences::assembly` and :python:`pangenome::heatmap` are
disconnected: nothing turns a group of genomes into an ANI matrix.
By adding :python:`fastani` (assembly + pangenome → ani::table), both
connections light up at once: getNcbiAssembly can feed into fastani, and
fastani can feed into ani_heatmap. Below we will render each of these
two connections as its own DAG, and close with a short remark on chaining
all three contracts end to end.

Modelling a new contract
============================================================

Metasmith models each tool as a contract between data types. Each contract consists of
required inputs and promised outputs.
fastANI calculates the average nucleotide identity (ANI) between two nucleotide sequences, typically genomes.
The contract for fastANI should therefore include that it requires a list of genomes and produces ANI values.
The data type :python:`sequences::assembly` already exists for genomes, but we will need to create a new one for ANI.

To begin, we will create a :python:`TransformInstanceLibrary` and add a stub for fastANI.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    ani_transforms_path = WORKSPACE/"ani_transforms"
    ani_transforms = TransformInstanceLibrary(ani_transforms_path)
    ani_transforms.AddStub("fastani")
    ani_transforms.Save()

Find and open the newly generated stub, which was just created under the folder :python:`ani_transforms_path`.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    ipynbButtonLink(url=ani_transforms_path/"fastani.py")

The stub consists of 4 parts: 

.. code-block:: python
    :caption: fastani.py
    :linenos:

    # First, the Metasmith API is imported.
    from metasmith.python_api import *

    # Second, the contract is defined.
    lib     = TransformInstanceLibrary.ResolveParentLibrary(__file__)
    model   = Transform()
    dep     = model.AddRequirement(lib.GetType("transforms::example input"))
    out     = model.AddProduct(lib.GetType("transforms::example output"))

    # Third, the protocol for executing the tool is defined as a function.
    def protocol(context: ExecutionContext):
        dep_path = context.Input(dep)
        out_path = context.Output(out)
        context.external_shell.Exec(f"touch {out_path.external}")
        return ExecutionResult(
            manifest=[
                {
                    out: out_path.local,
                },
            ],
            success=out_path.local.exists()
        )

    # Fourth, the above components are brought together 
    # to create the actual transform that Metasmith will use.
    TransformInstance(
        protocol=protocol,
        model=model,
        group_by=dep,
    )

The contract
------------------------------------------------------------

Have a look at the contracts of two contracts used in the My first worker tutorial.

**getNcbiAssembly**

.. code-block:: python
    :caption: example
    :linenos:
    
    # ...
    lib     = TransformInstanceLibrary.ResolveParentLibrary(__file__)
    model   = Transform()
    name    = model.AddRequirement(lib.GetType("ncbi::genome_name"))
    dep     = model.AddRequirement(lib.GetType("ncbi::assembly_accession"), parents={name})
    image   = model.AddRequirement(lib.GetType("env::ncbi-datasets.env"))
    fna     = model.AddProduct(lib.GetType("sequences::isolate_assembly"))
    faa     = model.AddProduct(lib.GetType("sequences::orfs"))
    gff     = model.AddProduct(lib.GetType("sequences::gff"))
    gbk     = model.AddProduct(lib.GetType("sequences::gbk"))
    # ...

**ppanggolin**

.. code-block:: python
    :caption: example
    :linenos:
    
    # ...
    lib     = TransformInstanceLibrary.ResolveParentLibrary(__file__)
    model   = Transform()
    pan     = model.AddRequirement(lib.GetType("pangenome::pangenome"))
    name    = model.AddRequirement(lib.GetType("ncbi::genome_name"), parents={pan})
    gbk     = model.AddRequirement(lib.GetType("sequences::gbk"), parents={name})
    image   = model.AddRequirement(lib.GetType("env::ppanggolin.env"))
    matrix  = model.AddProduct(lib.GetType("pangenome::ppanggolin_matrix"))
    pg      = model.AddProduct(lib.GetType("pangenome::ppanggolin_raw"))
    # ...

The :python:`ppanggolin` contract asks for a :python:`sequences::gbk`, which is one of the four
products of :python:`getNcbiAssembly`. Both also require an environment, which provides the software tool itself.

The :python:`parents` argument says how inputs relate. :python:`ppanggolin` takes the
:python:`sequences::gbk` of each genome name under one pangenome. These are the parent links
you registered in the My first worker tutorial: pangenome, then genome name, then accession.

.. tip::

    Type names are written as "namespace::type", where the namespace is the name of a collection of related types
    within a :python:`DataTypeLibrary`.

    More on `data types <../usage/data.html>`_ 

Let's take a peek at the :python:`sequences` namespace provided by the standard library.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    ipynbButtonLink(url=MLIB/"data_types/sequences.yml")

.. code-block:: yaml
    :caption: example
    :linenos:

    types:
        assembly:
            properties:
                Format: FASTA
                Data: DNA sequence
                ext: fna
        gbk:
            properties:
                Format: genbank file
                ext: gbk
        # ...

The :python:`assembly` type is described as a fasta file of nucleotide sequences,
which matches the expected input of fastANI. :python:`getNcbiAssembly` produces a
:python:`sequences::isolate_assembly`, which extends :python:`sequences::assembly`.
A contract that asks for :python:`sequences::assembly` accepts it, and any other
type that extends it. fastANI therefore plugs into :python:`getNcbiAssembly` and into
every other tool that produces an assembly.

Let's modify the stub based on what we've learned.

.. code-block:: python
    :caption: fastani.py
    :linenos:

    # ...
    lib     = TransformInstanceLibrary.ResolveParentLibrary(__file__)
    model   = Transform()
    pan     = model.AddRequirement(lib.GetType("pangenome::pangenome"))
    name    = model.AddRequirement(lib.GetType("ncbi::genome_name"), parents={pan})
    asm     = model.AddRequirement(lib.GetType("sequences::assembly"), parents={name})
    image   = model.AddRequirement(lib.GetType("ani::fastani.oci"))
    out     = model.AddProduct(lib.GetType("ani::table"))
    # ...

We could add an :python:`ani_table` to the :python:`pangenome` namespace
and the container image :python:`fastani.oci` to the :python:`env` namespace,
but let's create a new :python:`ani` namespace for the sake of this tutorial.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    ani_types_path = WORKSPACE/"ani_types.yml"
    ani_types_path.touch()
    ipynbButtonLink(url=ani_types_path)

Add the following to the newly created empty file. Since we are not currently
concerned with creating other contracts that will consume the ANI table, 
we will simply create a single property to describe :python:`ani::table`, effectively making it "atomic".
Setting the file extension :python:`ext: tsv` will tell Metasmith to create instances of :python:`ani::table`
in the form of :python:`*.tsv` and is purely cosmetic.

.. code-block:: yaml
    :caption: ani_types.yml
    :linenos:

    types:
        table:
            properties:
                _: average nucleotide identity table
                ext: tsv
        fastani.oci:
            properties:
                _: url for fastani container image

Our new namespace :python:`ani` has two types.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    ani_types = DataTypeLibrary.Load(ani_types_path)
    for name, model in ani_types:
        print(name, model)

    # prints:

    # table <{_:[average nucleotide identity],ext:tsv}:ubCCa4JV>
    # fastani.oci <[url for fastani container image]:BkrOOCzA>

We will need to inform the :python:`TransformInstanceLibrary` of available types.
The following will error because the fastANI contract doesn't agree
with the rest of the contract.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    ani_transforms_path = WORKSPACE/"ani_transforms"
    ani_transforms = TransformInstanceLibrary(ani_transforms_path)
    ani_transforms.AddTypeLibrary(lib=ani_types, namespace="ani")   # new
    ani_transforms.AddTypeLibrary(MLIB/"data_types/sequences.yml")  # new
    ani_transforms.AddTypeLibrary(MLIB/"data_types/pangenome.yml")  # new
    ani_transforms.AddTypeLibrary(MLIB/"data_types/ncbi.yml")       # new
    ani_transforms.AddStub("fastani")
    ani_transforms.Save()

The protocol
------------------------------------------------------------

The protocol is executed to fullfill the contract. First, we get instances for each of the
expected and promised data.

.. code-block:: python
    :caption: fastani.py
    :linenos:

    # ...
    def protocol(context: ExecutionContext):
        ipan = context.Input(pan)
        iasm = context.InputGroup(asm)
        iout = context.Output(out)

Next, we have to coerce the input files into what is expected by fastANI. The 
`documentation <https://github.com/ParBLiSS/FastANI>`_ suggests that a pairwise,
all vs all comparison requires a file specifying the file path to each genome per line.
No problem, we can write a bit of python to create the file.

.. code-block:: python
    :caption: fastani.py
    :linenos:

    genomes = "genomes.list"
    with open(genomes, "w") as f:
        for path in iasm:
            f.write(str(path.container)+"\n")

Since :python:`iasm` is an :python:`InputGroup`, the group can be iterated on to work with each element:

.. code-block:: python
    :caption: example
    :linenos:

    for instance in iasm:
        # do something with instance

The most important information held in these instance objects is the path to the given data, or the expected
path to the output data, where:

- :python:`iout.local` is the path within the current protocol
- :python:`iout.external` is the absolute path on the filesystem
- :python:`iout.container` is the path when viewed from inside a container

We can now use :python:`context.ExecWithEnv()` to specify how fastANI 
will be run with the newly created :python:`genomes` file.

.. code-block:: python
    :caption: fastani.py
    :linenos:

    threads = context.params.get('cpus')
    threads = "" if threads is None else f"--threads {threads}"
    context.ExecWithEnv(
        env = image,
        cmd = f"""
            fastANI {threads} --queryList {genomes} --refList {genomes} --output {iout.container}
        """,
    )

At the end of the protocol, we will report on the results by returning a manifest of outputs
and indicating success. The manifest is a list with one dict per product group. fastANI has one
group, so it returns one dict. A tool with alternative outputs is covered in
`Contracts <../usage/transforms.html>`_.

.. code-block:: python
    :caption: fastani.py
    :linenos:
    
        return ExecutionResult(
            manifest=[
                {
                    out: iout.local,
                },
            ],
            success=iout.local.exists(),
        )

Create the TransformInstance
------------------------------------------------------------

With both the protocol and contract created, we can formally define the contract
for fastANI, along with default resource requests such as cpu, memory, and upper bound for runtime.
The :python:`group_by` parameter specifies how to group consecutive inputs. In this case,
all other inputs will be grouped by the pangenome, which collects the
:python:`sequences::assembly` of every genome under it into one step.

.. code-block:: python
    :caption: fastani.py
    :linenos:

    # ...
    TransformInstance(
        protocol=protocol,
        model=model, # the contract
        group_by=pan,
        resources=Resources(
            cpus=4,
            memory=Size.GB(8),
            duration=Duration(hours=3),
        )
    )

The full :python:`fastani.py`.

.. code-block:: python
    :caption: fastani.py
    :linenos:
        
    from metasmith.python_api import *

    lib     = TransformInstanceLibrary.ResolveParentLibrary(__file__)
    model   = Transform()
    pan     = model.AddRequirement(lib.GetType("pangenome::pangenome"))
    name    = model.AddRequirement(lib.GetType("ncbi::genome_name"), parents={pan})
    asm     = model.AddRequirement(lib.GetType("sequences::assembly"), parents={name})
    image   = model.AddRequirement(lib.GetType("ani::fastani.oci"))
    out     = model.AddProduct(lib.GetType("ani::table"))

    def protocol(context: ExecutionContext):
        ipan = context.Input(pan)
        iasm = context.InputGroup(asm)
        iout = context.Output(out)

        genomes = "genomes.list"
        with open(genomes, "w") as f:
            for path in iasm:
                f.write(str(path.container)+"\n")

        threads = context.params.get('cpus')
        threads = "" if threads is None else f"--threads {threads}"
        context.ExecWithEnv(
            env = image,
            cmd = f"""
                fastANI {threads} --queryList {genomes} --refList {genomes} --output {iout.container}
            """,
        )

        return ExecutionResult(
            manifest=[
                {
                    out: iout.local,
                },
            ],
            success=iout.local.exists()
        )

    TransformInstance(
        protocol=protocol,
        model=model, # the contract
        group_by=pan,
        resources=Resources(
            cpus=4,
            memory=Size.GB(8),
            duration=Duration(hours=3),
        )
    )

Testing
============================================================

Our :python:`TransformInstanceLibrary` should now save sucessfully.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    ani_transforms_path = WORKSPACE/"ani_transforms"
    ani_transforms = TransformInstanceLibrary(ani_transforms_path)
    ani_transforms.AddTypeLibrary(lib=ani_types, namespace="ani")
    ani_transforms.AddTypeLibrary(MLIB/"data_types/sequences.yml")
    ani_transforms.AddTypeLibrary(MLIB/"data_types/pangenome.yml")
    ani_transforms.AddTypeLibrary(MLIB/"data_types/ncbi.yml")
    ani_transforms.AddStub("fastani")
    ani_transforms.AddStub("ani_heatmap")
    ani_transforms.Save()

.. note::

    The :python:`ani_heatmap` stub is added so the solver can find a
    *downstream* consumer of :python:`ani::table`. We won't run it —
    the default stub body just :python:`touch`-es an output file, which
    is enough for the DAG demonstrations below. A real :python:`ani_heatmap`
    would render an SVG from the all-vs-all similarity table.

    Open the generated :python:`ani_heatmap.py` and replace its contract
    lines with the following (leave the default protocol body and
    :python:`TransformInstance(...)` call untouched):

    .. code-block:: python
        :caption: ani_heatmap.py

        lib   = TransformInstanceLibrary.ResolveParentLibrary(__file__)
        model = Transform()
        ani   = model.AddRequirement(lib.GetType("ani::table"))
        out   = model.AddProduct(lib.GetType("pangenome::heatmap"))

To test fastANI, we will need to prepare inputs and the container image.
Deploy the worker from the My first worker tutorial, then register the same three genomes.
The container image is one more given, typed with the new :python:`ani::fastani.oci`.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    worker = Agent(
        home=Source.FromLocal(WORKSPACE/"msm_home"),
        runtime=Runtime.DOCKER,
    )
    worker.Deploy()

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
    givens.Value("fastani.oci", "docker://staphb/fastani:1.34", "ani::fastani.oci")

    inputs = givens.Build(
        WORKSPACE/"ani_test_inputs.xgdb",
        type_library_paths=[MLIB/f"data_types/{n}.yml" for n in ["ncbi", "sequences", "pangenome"]],
        types={"ani": ani_types},
    )

We will prepare resources and contracts using the same method shown in the My first worker tutorial.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    resources = [
        DataInstanceLibrary.Load(MLIB/f"resources/{n}")
        for n in ["env"]
    ] + [
        view
        for view in inputs.AsSamples("ani::fastani.oci")
    ]

    transforms = [
        TransformInstanceLibrary.Load(MLIB/f"transforms/{n}")
        for n in ["logistics"]
    ] + [
        ani_transforms
    ]

Run it on its own
------------------------------------------------------------

Run the contract by itself before you ask the solver for a workflow. The solver checks that the
contract connects. It does not check that the command line inside the protocol is correct. Only
running the protocol does that, and a whole workflow is a slow way to find a typo.

:python:`msm run` executes one contract against files you supply. It skips the solver and
Nextflow, and it uses the same code that runs a workflow step.

Register the inputs first. ``-i`` names an item in a data instance library, not a path on disk. A
workflow would fetch the genomes through :python:`getNcbiAssembly`, so download two of them
yourself for this test.

.. code-block:: bash
    :caption: Terminal

    $ echo '{"logistics": "pangenome"}' > pangenome.json
    $ echo DH10b > DH10b_name.txt
    $ echo K12 > K12_name.txt
    $ echo "docker://staphb/fastani:1.34" > fastani.oci

    $ msm data create ./run_inputs.xgdb --type-lib ./ani_types.yml \
        --type-lib MetasmithLibraries/data_types/pangenome.yml \
        --type-lib MetasmithLibraries/data_types/ncbi.yml \
        --type-lib MetasmithLibraries/data_types/sequences.yml
    $ msm data add-item ./run_inputs.xgdb --path ./pangenome.json --dtype pangenome::pangenome
    $ msm data add-item ./run_inputs.xgdb --path ./DH10b_name.txt --dtype ncbi::genome_name --parent pangenome.json
    $ msm data add-item ./run_inputs.xgdb --path ./K12_name.txt --dtype ncbi::genome_name --parent pangenome.json
    $ msm data add-item ./run_inputs.xgdb --path ./DH10b.fna --dtype sequences::assembly --parent DH10b_name.txt
    $ msm data add-item ./run_inputs.xgdb --path ./K12.fna --dtype sequences::assembly --parent K12_name.txt
    $ msm data add-item ./run_inputs.xgdb --path ./fastani.oci --dtype ani::fastani.oci

    $ msm run ani_transforms/fastani.py \
        --agent-home ./msm_home \
        -d ./run_inputs.xgdb \
        -i pan=pangenome.json \
        -i name=DH10b_name.txt \
        -i name=K12_name.txt \
        -i asm=DH10b.fna \
        -i asm=K12.fna \
        -i image=fastani.oci \
        -w ./fastani_out

Each ``-i`` names the variable the requirement was assigned to in :python:`fastani.py`. That file
declares :python:`pan`, :python:`name`, :python:`asm` and :python:`image`. :python:`name` and
:python:`asm` repeat because the step takes one of each per genome.

The library is the same channel a generated workflow reads, which is why this test tells you
something a bare path could not: an item carries the type you gave it and the parents you recorded,
so a protocol asking :python:`context.SourceOf` gets the answer it will get in a DAG.

Metasmith finds the contract library by walking up from the contract file to
:python:`ani_transforms`. The worker supplies the container runtime, so deploy one first.

Read the products at the end of the run, then edit the protocol and run it again. See
`Contracts <../usage/transforms.html>`_ for the full description of this command.

Upstream chain
------------------------------------------------------------

The first DAG demonstrates how :python:`fastani` plugs into the *existing*
:python:`getNcbiAssembly` contract. We start from NCBI accessions and
target :python:`ani::table`; the solver discovers the chain
``getNcbiAssembly → fastani`` automatically.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    upstream_targets = TargetBuilder()
    upstream_targets.Add("ani::table")
    task = worker.GenerateWorkflow(
        samples=inputs.AsSamples("ncbi::assembly_accession"),
        resources=resources,
        transforms=transforms,
        targets=upstream_targets,
    )

    upstream_dag = task.plan.RenderDAG(WORKSPACE/"ani_dag_upstream.svg")
    ipynbButtonLink(upstream_dag)

.. figure:: /_static/dag_ani.svg
   :align: center
   :width: 70%
   :alt: the upstream chain — getNcbiAssembly feeds fastani

   :python:`getNcbiAssembly` produces :python:`sequences::assembly`, which
   :python:`fastani` consumes to produce :python:`ani::table`.

Downstream chain
------------------------------------------------------------

The second DAG demonstrates how :python:`fastani` plugs into the *new*
:python:`ani_heatmap` stub. We mock a starting set of
:python:`sequences::assembly` samples and target :python:`pangenome::heatmap`;
the solver discovers the chain ``fastani → ani_heatmap``.

.. code-block:: python
    :caption: Jupyter
    :linenos:

    # mock assemblies: the solver only needs samples to plan a DAG,
    # and nothing reads their content
    demo = worker.PoolGivens()
    group = demo.Value("pangenome.json", {"logistics": "pangenome"}, "pangenome::pangenome")
    for name in ["DH10b", "K12"]:
        genome = demo.Value(f"{name}_name", name, "ncbi::genome_name", parents=[group])
        demo.Value(f"mock_{name}.fna", ">mock\nACGT\n", "sequences::assembly", parents=[genome])
    demo.Value("fastani.oci", "docker://staphb/fastani:1.34", "ani::fastani.oci")
    ani_demo_inputs = demo.Build(
        WORKSPACE/"ani_demo_inputs.xgdb",
        type_library_paths=[MLIB/f"data_types/{n}.yml" for n in ["ncbi", "sequences", "pangenome"]],
        types={"ani": ani_types},
    )

    downstream_resources = [
        view for view in ani_demo_inputs.AsSamples("ani::fastani.oci")
    ]
    downstream_targets = TargetBuilder()
    downstream_targets.Add("pangenome::heatmap")
    downstream_task = worker.GenerateWorkflow(
        samples=ani_demo_inputs.AsSamples("sequences::assembly"),
        resources=downstream_resources,
        transforms=transforms,
        targets=downstream_targets,
    )

    downstream_dag = downstream_task.plan.RenderDAG(WORKSPACE/"ani_dag_downstream.svg")
    ipynbButtonLink(downstream_dag)

The rendered DAG shows :python:`fastani` producing :python:`ani::table` and
:python:`ani_heatmap` consuming it to produce :python:`pangenome::heatmap`.

Chaining all three
------------------------------------------------------------

.. tip::

    Targeting :python:`pangenome::heatmap` from :python:`ncbi::assembly_accession`
    sources directly would produce the full chain
    ``accession → assembly → ani::table → heatmap`` in a single DAG.
    The construction is identical — change only the target on the upstream
    plan above and let the solver discover the full chain. We don't
    demonstrate it here; the two demonstrations above already cover both
    of the new connections in isolation.

Stage and run
------------------------------------------------------------

Finally, we can stage and run the upstream task to actually compute an
ANI table. The following also includes a bit of resource tweaks to let the
three download steps execute concurrently.

.. code-block:: python
    :caption: Jupyter
    :linenos:
        
    worker.StageWorkflow(task, on_exist="update")

    worker.RunWorkflow(
        task,
        config_file=worker.GetNxfConfigPresets()["local"],
        params= dict(
            executor=dict(
                cpus=14,
                queueSize=3, # explicitly set 3 jobs to run in parallel
            ),
            process=dict(
                tries=1,
            ),
        ),
        resource_overrides={
            "*": Resources(
                memory=Size.GB(1),
            ),
            "fastani": Resources(
                cpus=14, # give fastANI all the threads
            )
        }
    )

.. tip::

    It is possible to perform a dry run by setting :python:`stub_delay` to a positive number.
    This will have nextflow execute mock protocols for each process.

    .. code-block:: python
        :linenos:

        worker.RunWorkflow(
            # ...
            stub_delay=3.0,
        )

Once complete, we can have a look at the results.

.. code-block:: python
    :caption: Jupyter
    :linenos:
        
    results_path = worker.GetResultSource(task).GetPath()
    results = DataInstanceLibrary.Load(results_path)

    ipynbButtonLink(results_path/"_metadata/logs.latest/nxf_report.html")

    for path, type_name, endpoint in results.Iterate():
        if path.is_absolute(): continue # inputs have absolute paths
        ipynbButtonLink(results_path/path, f'view {type_name} {path.name}')

Next steps
============================================================

Other tutorials are available in the section panel on the left.
