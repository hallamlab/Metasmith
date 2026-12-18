# The standard transform library — authoring notes

The type system, the solver, and the execution model are the engine's and are
documented in `docs/metasmith/architecture.md`; what this module *is* and how it
relates to its neighbours is `docs/metasmith_libraries/architecture.md`. This
file is only about authoring the
library that sits on top of them: what the build guarantees, how an environment is
declared, and the handful of rules whose failure mode is silence rather than an
error.

Paths here are repo-relative. The library is `src/metasmith_libraries/`; its tests
are `tests/metasmith_libraries/`, its conda recipes `envs/metasmith_libraries/`,
and its research drivers `research/metasmith_libraries/`.

## What goes in this file

Authoring rules for this library: what the build guarantees, how an environment is declared,
and the handful of conventions whose failure mode is silence rather than an error. Not what the
library contains — the tree is that — and not the engine's behaviour, which is
`docs/metasmith/architecture.md`.

## The build is not optional

    dev/libraries.sh -bm    # compile _metadata/ -- seconds
    dev/libraries.sh -b     # the same, then solve every template -- much slower

`-bm` rebuilds every `_metadata/` from the source YAML and transform Python. `-b`
adds the template gate on top; take that before you push a transform whose products
changed shape, not every time you need a working tree.

**`_metadata/` missing is fatal, not cosmetic.** With sources present and
`_metadata/index.yml` absent, a solve does not degrade to resolving fewer types — it
raises before planning begins. Nothing about a library that resolves nothing
announces itself in the GUI, so treat a fresh checkout as unusable until this has run.

Two invariants the build enforces, both by failing:

- every `resources/env/<tool>.env` has a matching type in `data_types/env.yml`
- every `lib.GetType("ns::type")` reached from a transform exists in `data_types/ns.yml`

and one it enforces by solving: a transform whose products change shape takes its
templates down here, by name, rather than in someone's GUI a week later.

**A library's target vocabulary is its declared types plus their ancestors.** A target
names a type, and a type is nameable only if some loaded transform library carries it.
`_metadata/types/` therefore keeps every type a transform declares *and* every type those
declarations satisfy -- `sequences::reads` survives in `logistics` because `long_reads`
extends it, though nothing there names `reads` outright. Load the library that produces
the thing you are asking for and the ancestor is nameable; the failure otherwise reads
`no transform library declares [ns::type]`.

## Environments

`resources/env/<tool>.env` declares a tool's environment generically: an optional
`container:` (a `docker://…` OCI URI, used by the DOCKER/APPTAINER runtimes) and an
optional `conda:` (an env name, used by MAMBA). One `.env` serves both worlds; the
engine picks by the global runtime. To add one:

1. add the type to `data_types/env.yml` with `extends: env` and a `provides` list
2. write `resources/env/<name>.env` with `container:` and/or `conda:`
3. for a conda arm, add `envs/metasmith_libraries/tools/<name>.yml` — or re-run
   `envs/metasmith_libraries/gen_tool_envs.py`, which derives biocontainers specs
   automatically and leaves its `HAND_WRITTEN` set alone
4. rebuild; `dev/libraries.sh --create-envs` materialises the conda envs to test against

**`provides` is a MATCHED PROPERTY SET, not documentation.** An env satisfies a requirement
when the requirement's properties are a subset of the instance's, so listing one more tool
makes that env a property-superset of every env offering a subset -- and each of their
requirements becomes satisfiable by it too. Adding `py/polars` to `python_for_data_science`,
which is TRUE of the 1.4.0 image, made it subsume `polars.env` and moved five of the eleven
shipped template plans. List what an environment OFFERS, not what its image happens to
contain, and re-solve the templates after touching a `provides` line.

**Pin by digest and say what the digest is.** A tag is not stable and a digest is not
readable, so a bare digest with no comment is a pin nobody can audit. A tag can also stop
resolving outright: `stringtie` was pinned to `2.2.3--h43eeafb_1`, which quay no longer
serves at all, and the pull fails rather than fetching something else. This is not
hypothetical: `python_for_data_science` was once pinned to a digest that resolved to
an *older* image than its version number suggested and carried no polars at all —
80 tasks in one run died on `ModuleNotFoundError` after their expensive work had
already succeeded. Every digest here carries a comment naming the tag it is, the date,
and what was verified inside it.

**`python_for_data_science` carries no pyarrow.** Parquet under that env goes through
`lib::fabfos_evidence`'s `read_parquet` / `write_parquet`, which select polars or pyarrow
by what the interpreter has — the same module is imported outside any container, where
pyarrow is what exists. `pd.read_parquet` and `DataFrame.to_parquet` are pyarrow front
ends and fail there, at module import, after the expensive lanes have already succeeded.

`ExecWithContainer` and the two `if*Do` arms are retired; the engine rejects all three
statically. One call launches a tool — `context.ExecWithEnv(env=, cmd=)` — and the agent's
runtime decides how. See `docs/metasmith_libraries/ENV_PORT.md`.

**A bind goes through `context.Mount(src, dst)`.** Put the path it returns in the command. A
raw `(src, dst)` tuple raises before the tool runs, under every runtime.

## A licensed tool is an input and a build

A tool whose licence forbids redistribution has no `resources/env/` file and no published image.
The user's download is a `licensed::<tool>_package` input. A `build*Image` transform turns it into
the tool's `env::<tool>.env` with `context.BuildImage`, from the recipe in
`resources/lib/licensed_<tool>/`. The recipe is one `install.sh` that both its `Dockerfile` and
its `apptainer.def` run. The cache keeps the built image, and the lane runs in it.

- Give the package type an `obtain_from:` URL. A plan that needs the package and lacks it names that URL.
- A prebuilt image file given as the env (a SIF, or a `docker save` archive) satisfies the lane with no build.
- **CAUTION** apptainer builds from a definition file only where user namespaces or fakeroot are enabled. Where they are not, build the SIF elsewhere and give it as the env.

## A large download is a fetch and a build

Fetch on `local` into `context.StagingDir()` with `FetchCommand`, and move the files into the
product. Unpack, index and check content in a second transform that runs on a compute node.
`downloadKofamDB` and `buildKofamDB` are the reference. A check or an unpack inside the fetch
runs on a shared login node, and a retry of it fetches everything again. The reasons are in
`docs/metasmith_libraries/architecture.md`.

Give the fetch `download_size=Size.GB(n)` with a trailing comment naming the source of the
number, on one line of its own. A setup run sums it into the size the user confirms before it
starts. A fetch without it shows as unknown.

Declare every address a download fetches in a module-level `URLS`, a dict from a name to a URL, or to a
list of mirrors of one file, and read the protocol's fetches from it. `tests/metasmith/deploy/test_download_urls.py`
probes each one in the release gate, so a moved link is fixed by editing `URLS`. `URLS` stays in the source
hash on purpose: a different address can serve different bytes, so it re-fetches. A mirror override takes
`Rebase(url, default_base, override)`. A name the run only learns from a listing (a part list, a taxgroup) is
represented by one fixed file. A tool that fetches by its own means goes in `EXEMPT` in
`tests/metasmith/unit/test_download_contracts.py`, with the reason.

## A task reads a copy of its inputs

A task that runs in node-local scratch reads a private copy of every input, which the engine
makes before the protocol starts. `context.Input(...)` returns the copy. Do not copy an input
inside a protocol, with one exception. A tool container sees its inputs read-only, so for a tool
that must write into or beside its input, copy that input into the work folder first.

Set `stage: link` on a data type that is too big to copy for every task. Its inputs are read in
place at their source path, and a child type inherits the flag through `extends`. The flag does
not change the type key. `ref::metabuli_ref` in `data_types/ref.yml` is the reference.

**CAUTION** Never set `stage: link` on a type that holds a SQLite database. The reason is in
`docs/metasmith/source/usage/nextflow.rst` under Troubleshooting.

## Three rules that fail quietly

**A collecting transform must not pair two grouped slots by position.**
`InputGroup(a)[i]` and `InputGroup(b)[i]` arrive in independent task-arrival order and
are deduped separately, so the only thing relating them is declared lineage:
`context.SourceOf(item, other_slot)` answers which item of `other_slot` a given item
descends from. `transforms/pangenome/ppanggolin.py` is the reference — it names each
genome from the `ncbi::genome_name` its gbk descends from. `quality_mags.py` shows the
older in-band alternative (join on a key present in both files) for the cases where no
lineage relates them.

**Anything downloaded from an accession is named by whoever asked for it, not by its
header.** `ncbi::genome_name` sits above `ncbi::assembly_accession` in lineage, so every
product of `getNcbiAssembly` inherits it. That transform *requires* a name and never
reads one — the declaration exists solely to put it in the lineage — which means every
caller registering an accession must register a name above it. No GenBank field works
instead: `ORGANISM` is bare species for most isolates, `DEFINITION` carries the strain
only sometimes, and two assemblies of one species collide under either. PPanGGOLiN then
refuses the whole run over duplicate names.

**A product group is one possible outcome.** Products a tool always writes together go in
one group, through consecutive `AddProduct()` calls. `NewProductGroup()` declares an alternative,
and the planner prepares a separate route below each group. A tool that writes several products
at once but declares them as groups gets a plan in which no route reads two of them together.
A fork's manifest holds one dict per group it wrote, and each dict names every product of that
group. The bootstrap fails a task whose dict is not one whole declared group.
`tests/metasmith/flow/test_forks.py` holds the worked fixtures.

## An annotator emits its hits and its descriptions

Two products, not one: a hit table keyed on an accession, and a table mapping that
accession to what it means. The description is written once per key rather than repeated
on every hit row, and both halves travel as chunks — a `<type>_descriptions_chunk`
beside the `<type>_chunk`, merged with the keys deduplicated by the lane that reads them.
`transforms/functionalAnnotation/diamond_uniref50.py` and `lanes/kofam_lane.py` are the reference.

**A merged description table is only delivered if it is a target.** A run publishes what was
asked for and nothing else, so a template naming `annotation::kofamscan_results` and not
`annotation::kofamscan_descriptions` gets one of the two files.

## A consumer reads lane tables, never a raw tool output

Each annotation lane has one standardizing step, `transforms/functionalAnnotation/lanes/<lane>_lane.py`,
after its search. A search that emits `*_chunk` types has no separate merge step: the lane concatenates
the chunks with `lib::fabfos_gpr/fold_chunks.py` and also publishes the merged types, which other
transforms read. It writes `annotation::<lane>_lane_table`: the columns
`ANNOTATION_COLS` in `lib::fabfos_gpr/annotation_table.py` names, then the lane's own fields as
`<lane>_<field>` columns. A lane whose calls are motifs within the protein also writes
`annotation::<lane>_hits`, one row per hit. A consuming tool requires only the lane tables it
reads, so deselecting a lane deselects only its readers.

- Add a lane's parsing to `annotation_table.py`. Do not parse a tool's output in a consumer.
- Give a field a consumer needs as a lane extra. Prefix it `x_` in the parser.
- **CAUTION** Do not make a consumer require `annotation::annotation_table`. It requires every
  lane, the licensed MetaCyc lane included, so its reader plans every search.

## A variadic input may declare a default set

Give a variadic requirement `default=[lib.GetType(...), ...]` when one member set suits a user
who names none. Without a default, a target that needs the contract's product must name a set,
and the contract never runs as an intermediate. A set a target names overrides the default for
its whole case.

- Choose members that some transform in the library makes. A member nothing makes leaves the
  default unreachable, and the solve fails as a missing route, not as a set error.
- Make each member a narrower type of the requirement. The build refuses any other member.

## Templates

A template is a starting point a user picks in the GUI: a `metasmith.Template` whose input
paths are `DEFERRED`, saved as `templates/<name>/spec.yml` with the deferred input
library packed inline. It holds a list of cases, each with its own targets, over that one
library. It is the same shape a stored workflow is, so a template validates the way a
workflow does, by planning. Shipping them beside the transforms is what makes versioning
free: a template arrives in the same commit as the transforms it names and cannot be older
than the library it was found in.

An author is a module here defining `NAME`, `DESCRIPTION` and `build_template(rebuild=False)`,
listed in `build_templates.py`; `_authoring.py` owns the rest. Read
`pangenome_heatmap_from_assembly.py` first — it is the smallest complete example. One
that cannot ship stays listed in `BLOCKED` with the reason rather than being deleted, so
a build that omits it does not read as "these are all the templates there are".

Each template ships its solve as `cached_solve.yml` beside the spec. Never edit it. Run
`dev/libraries.sh -b` after a change to a transform, a type or a template, and commit the files it
rewrites. The golden test fails when a committed file differs from a fresh solve.

Five rules, each quiet if you break it:

- **Pin every target that descends from an ambiguous type.** A target names a type, and
  the solver may satisfy it from any transform producing a subtype — so once a second
  producer joins a type (`spades_assembly` beside `megahit_assembly` under
  `sequences::assembly`), each unpinned target downstream is free to be answered from a
  different one. The retired `metagenomics_from_paired_reads` then ran both assemblers and split its
  binning across them, and the search that found that took ~190s and 6 GB where the
  pinned form takes 3s. Neither symptom names its cause: the plan is valid, and the cost
  lands on whoever is waiting behind the GUI's plan lock. Write the shared ancestor as
  target 0 and hang the rest off it with `parents=[0]`.
- **No agent.** A template says what to build, never where. Whoever loads it supplies the host.
- **References stay inside the repo.** `Template.Save` refuses one that does not, because an
  absolute path is one machine's checkout and arrives at a colleague naming nothing.
- **Nothing rendered ships.** `--dag` writes an SVG under a git-ignored path so you can see
  whether the spec you wrote is the one you meant. The repository ships the spec; the GUI
  draws it in its own theme.
- **The input library is built once, then loaded back.** Deferred paths are minted on
  `AddItem` and identity follows the path, so re-minting on every build would change the
  template's task key each time and pile up duplicate rows. `--rebuild` is the deliberate
  way to start over after changing what the inputs *are*.

## A protocol body is not a place to keep a program

A transform that only calls somebody else's tool stops at a shell command. Anything with
an algorithm in it — a reshape worth testing, a scoring pass, a model wrapper — goes in a
file under `resources/lib/`, is declared as a `lib::` type, and is taken as a requirement
like any other input. Reached that way it is staged by the same mechanism as a reference
database: no container change, no bind, no copy.

The failure of the alternative is not aesthetic. A program inside a string literal has no
import graph, no syntax check, no test and no diff granularity, and interpolating paths
into it with `.format()` means every one of its callers can silently pass the wrong thing.
Take arguments on argv instead, and let the file be a file.

The rule for shape: one file when the method is one file, a directory when several modules
belong together. Build-side helpers go in `buildlib::` rather than `lib::`, because `lib::`
ships in the wheel and nothing in that namespace runs during a pipeline.

## Drivers

Template authors live here in the package. Everything under
`research/metasmith_libraries/` runs against a real cluster, except the probes, which solve
and open nothing. `probe_ambiguity.py` takes library names and lists every requirement with
more than one producer — the first question to ask of a solve that suddenly costs minutes.
**CAUTION** `probe_planner.py` is not the generic "why did the planner add that step" tool
its name suggests: it is bound to the deep-learning embedding target set through
`_dl_embeddings`. Copy `probe_kbase_parity.py` for a new target set.

- **Public-repo-safe config.** No hardcoded absolute paths, allocations, usernames or DB
  paths. Site-specific values come from env vars with `<placeholder>` defaults (`MSM_SRC`,
  `MSM_HPC_HOST`, `MSM_SLURM_ACCOUNT`, `MSM_REF_DB_DIR`, …); HPC drivers
  `require_configured()` and exit if a placeholder is unfilled.
- **A `sample_type` masks the library down to that row's lineage.** Anything with no lineage
  relation to it — a weight tarball, a reference DB — becomes invisible to the plan and comes
  back as a `download*` step. Leave the sample type unset, list the entry in
  `shared_input_paths`, or parent the entry to the sample row. Reach for the last when the
  reference has no producer at all — `ref::mnxr_lookup` and `ref::label_transfer_landmarks`
  are consumed by `gpr_4lane` and the pbert lane and produced by nothing, so there is no `download*` step to
  fall back to and an invisible one takes the whole plan down.
- To force all sibling transforms (e.g. all three binners), target a downstream that requires
  them all (`sequences::das_tool_bin_fasta`), or give each sibling's target a distinct parent.
  An *unpinned* `taxonomy::checkm_stats` target binds to whichever single bin type the search
  reaches first.
- **The quality MAGs cannot be scored.** `binning_local::quality_bin_fasta` (`quality_mags.py`,
  CheckM2 over DAS Tool's bins) carries no `genome_scope`, so it does not satisfy
  `sequences::putative_genome`. CheckM2 and GTDB-Tk's generic transforms never run on it. The
  `*_quality` copies take it instead.

## Layout

`transforms/*/_metadata/` and `resources/*/_metadata/` are build-generated — never
hand-edited, never committed. The hand-edited surface is `data_types/`, the
`resources/*/` instance files, and the transform `.py` files themselves.
`transforms/_template.py` is the minimal skeleton. Disabled transforms live in
`transforms/*/_disabled/` or are renamed `<name>.py.disabled` so the build skips them.

**`transforms/kbase/` is the one group whose every body has been executed.** Curation round 5
ran twenty of its twenty-one against real fixtures on one host and recorded what was checked
in each product; `build_tree/gtdbtk_tree.py` is the exception, and its body says so. That is
worth knowing when you change something they share, because it is also the only group where
"did it still run?" is a question the repository can answer.
`research/kbase/curation/r5/runs.md` is that record; `transforms/kbase/README.md` says the rest.

**`transforms/aspire/` is generated from one table.** `transforms/aspire/_generate.py` holds one
row per transform and writes both `data_types/aspire.yml` and every stub transform. Edit the row,
regenerate, then run `dev/libraries.sh -bm`, then `_generate.py --lint`. The generator rewrites
only files that begin with its banner. A file without the banner is a real body and is never
touched, so a row edit must be mirrored in that body by hand. **CAUTION** delete the banner line
when you write a real body, or the next regenerate replaces it with a stub. `--lint` fails until
each real body's requirements, products and grouping match its row. Dropping a transform means
dropping its types from the same table, because `aspire.yml` is rewritten from the table
wholesale.

**`transforms/geoquery/lanes/` is generated from the adapter package's `sources.tsv`.**
`transforms/geoquery/_generate.py` writes one fetch lane per row and its type below the marker in
`data_types/geoquery.yml`. It deletes the lanes of rows that left. The template reads its source
set from those types, so regenerate before you rebuild `geoquery_from_aoi_table`. Edit the row,
never a lane.
