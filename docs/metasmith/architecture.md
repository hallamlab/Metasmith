# metasmith — the engine

## What goes in this file

The architectural brief for someone about to *change* metasmith: the concepts the code is
organised around, the invariants spanning more than one file, and the traps whose evidence
lives somewhere unreadable from here — a cluster, a scheduler, an upstream bug.

The test for a paragraph is: **would reading the code have told me this?** If yes, it does not
belong. Signatures, flag lists and command trees are recoverable by reading; why a shape was
chosen, which two files must agree, and what breaks silently when they stop agreeing are not.
Prefer the rule to the instance. Keep what a postmortem proved, drop the story.

Authoring a transform is the standard library's subject, not this file's — see
`src/metasmith_libraries/AGENTS.md`.

## What it is

A workflow generation system for bioinformatics. You declare what data you have, what result
you want, and which tools exist; the planner searches backwards for a chain connecting them,
compiles it to Nextflow, and runs it. Nobody writes Nextflow. Adding a tool means one Python
file declaring inputs, outputs and how to run it, after which the planner uses it wherever it
helps.

## The type system

The hardest part of the repo; everything else is downstream. Read
`src/metasmith/models/solver.py` alongside this section.

**A type is a set of strings.** `Node` — base of both `Endpoint` (a free-floating type) and
`Dependency` (a slot on a transform) — is a set of property strings plus a set of parent
Nodes. No class hierarchy, no name on the object, no runtime type beyond that. A keyed YAML
property becomes a compact JSON string in the set; an unkeyed one is the bare string.
Everything the type system does is set algebra over those strings.

`extends` resolves **at parse time by union**, not as a link: a subtype's property set is its
own plus every ancestor's, flattened. Two consequences bite. A type may only extend one
defined *earlier in the same file*, since resolution walks the YAML in order. And once loaded
there is no inheritance to inspect — "is X a subtype of Y" is a subset test and nothing more.

**The name is not part of the type.** `DataTypeLibrary` is a `{name: Endpoint}` map holding no
back-reference, which is why `DataInstance` carries `dtype_name` separately. Equality and hash
are over `Signature()`, the hash of the sorted property set plus sorted parent keys. So two
differently-named types with identical properties are **one node** — they satisfy each other's
requirements and collapse in any set or dict, which is the most common way a library goes
subtly wrong. Give near-twins a distinguishing property rather than trusting names. Likewise
two slots of one type on a transform are `==`, so any code resolving a declared `parents={...}`
back to a slot must match by **object identity first** or it answers with whichever came first.

**More properties means more specific.** `x.IsA(y)` is `y.properties ⊆ x.properties`, read as
"x can be used in place of y". A subtype satisfies a supertype's requirement; never the
reverse. That asymmetry is load-bearing in every consumer, and reversing it yields a planner
that appears to work while building wrong chains. It is also why a requirement should be
written as loosely as the tool genuinely tolerates. `ext` is the one magic property —
`GetPreferredFileExtension` scrapes it back out to name output files.

**Lineage is part of identity.** A Node's parents fold into its `Signature()`, so a type with
lineage is a different node from the same type without. That is the mechanism behind every
"which one did this come from" feature. Two ordering rules follow, and they are one rule twice:
a transform's requirement may only name parents already added, and a target may only name
targets declared before it — **declaration order is the reference space** in both.

Lineage must be acyclic, and not for tidiness: `AsSamples` walks up to a node's ancestors and
back down to their descendants, so over a cycle one mask becomes the whole library.
`ops.data._assert_acyclic` refuses it wherever parents are set. Note `show_item_lineage`
reports the **transitive closure**, not the declared parents — a consumer that does not
collapse it again offers a grandparent whose removal silently reverts on the next load.

**A product group is one possible outcome.** `Transform.produces` is a `list[list[Dependency]]`.
Products a tool always writes together share one group. `NewProductGroup()` starts an
alternative, so a transform with several groups is a *fork*: each task writes one or more of
its groups, and the plan must hold a route below every group. No standard-library transform is a fork today; `tests/metasmith/flow/test_forks.py` pins the behaviour. The given transform reuses the shape for
sample families, which the solver branches into timelines. One solve plans for one group of each
fork (`Problem::outcome` in `src/workflow_solver/`), so a fork step in any one case's plan
carries exactly one declared group, and the witness checks that.

**What the solver does.** It works backwards from the target, carrying what it has and which
transforms remain candidates. The search itself is `src/workflow_solver/` — `msm_solver`, the only
implementation, reached through `solve_by_mcts`. An `Application` is one use of one transform — a
`{Dependency: Endpoint}` map of what filled each slot and what it produced — signed by the
transform key paired with each slot's filling endpoint. One transform on different inputs is a
different application; on the same inputs it dedupes.

When no complete plan exists, `WorkflowPlan.hints` carries structured `PlanHint` records with a
reverse-BFS chain, candidate transforms and near-misses ranked by property-Jaccard. Every
consumer is expected to surface them; a bare "no plan" is not an acceptable failure.
`too_general` leads because it is usually the whole answer: the direction rule above is the
most confusing thing the planner does, since registering a supertype of what a tool wants sends
the walk *past* the intended demand to dead-end hops later at something nobody mentioned. The
hint names both halves of the fix — the types that would satisfy the demand while still
describing the file, and any declared parent nothing registered could stand in for, which no
retyping supplies.

**Types are compiled once per library.** A namespace is the source YAML's filename stem, and a
duplicate namespace across directories raises. Each transform library carries its **own**
compiled `_metadata/types/`, so a new type must land in all of them (`metasmith build`).
Skipped, a plan becomes unreachable only from certain libraries — which reads like a solver bug
and is not.

**A library carries the types its own transforms declare, and `PruneTypes` is what establishes
that.** `Load` reads every file under `_metadata/types/` and takes each as a namespace, so the
prune only means something if it unlinks — a file left behind is a namespace nobody declared,
silently in force. Two consequences follow from the narrowing. A namespace present in a library
no longer implies the type is: resolve a name by asking for the *type*, never by finding the
first library holding its namespace. And a transform must reach every type it uses through
`AddRequirement`/`AddProduct` — a bare `GetType` the contract never mentions is invisible to the
prune and is gone on the next build.

## Data and transforms

**A leaf `DataInstance`'s `instance_id` is minted from its file, never from its type.** A file
of 1 MiB or less, or a directory whose files total 1 MiB or less (`__pycache__` aside), is named
by its library-relative path and its bytes, so a reinstall that moves the library keeps every
cache key; a value row by its path and text. A `lib::` resource directory is the case that
forced the directory half: each install clones it, and every download that reads it missed the
cache. A larger file or directory is named by its absolute path and mtime, because
bioinformatic inputs reach hundreds of GB and hashing them is off the table. A recorded id carries a stamp and is re-minted when its
file changes. Retyping keeps the id; changing a large file's path or touching it costs cache
reuse, and two different large files at one path and mtime collide; the escape is an explicit
user-driven fork. The id is *stored* per path rather than re-derived, so
anything moving a manifest entry must move its `instance_meta` with it — the fallback derives
from the library key, a hash of the whole manifest, which would make one row's identity a
function of every other row's. The id survives `WithDType()` retyping and `Pack()`/`Unpack()`,
which is what makes `Load()` + `Trace()` the correct way to map results back to inputs, never
filename or work-directory parsing.

A transform is one Python file in three parts — contract, protocol, instance. Per-slot lineage
(`AddRequirement(..., parents={...})`) is why a transform's requirements must be indexed by
slot rather than as a set of types: bbduk does not want three files, it wants the reads
belonging to *this* metadata.

**A transform never learns which runtime it is on, and does not need to.** It makes one call,
`ExecWithEnv(env=, cmd=)`, naming what to run and the environment to run it in; the `env`
package owns every per-runtime difference: which key of the environment resource is read,
bind dialect, whether a container boundary exists, GPU flags.
Code branching on the runtime is a bug — declare the need instead. That holds inside `env` too:
`MakeBindsParam` is the only place a mount is spelled, and rendered shell templates must
interpolate it rather than hand-write a flag, since a literal reads correctly under the runtime
its author had in mind and is silently wrong under the other.
`test_env_deploy_scripts.py::TestBindDialectPurity` holds that line by scanning each rendered
script for the other dialect's tokens. `ExecWithEnv(args=[...])` appends verbatim runtime
flags just before the image, so a flag passed there beats the framework default of the same
name — but the dialect is the caller's problem, and mounts go through `context.Mount`.

**A mount is one call, because the bind and the path a command uses must agree.**
`context.Mount(src, dst)` is the bind itself and returns the path to put in the command: `dst`
under a container and `src` on a host process. A command therefore cannot name a path the
runtime did not bind. Without a container a Mount binds nothing, and a raw `(src, dst)` tuple
still raises, so a transform that skipped the call fails before its tool runs. A transform
that sets a fake `HOME` through a Mount gets the real `HOME` on a host process, which is
writable there. `context.RunsInContainer()` is for a tool whose product records the path it
was built at, never for a second command: VirSorter2's conda env names hash its database path,
so both its transforms refuse a host runtime by name.

The protocol sees three path views (`.local`, `.container`, `.external`), identical under a
runtime with no container boundary.

**Write the product AT the output path, never beside it under a friendlier name.** The engine
names every output and the generated process collects exactly that glob, so a file written next
to it is invisible: the step does its work, reports success internally, and the task dies on a
failed `ls`. Nothing downstream can read a host or a sample out of those names, so attribution
must come from file *content*.

**A run publishes its targets and nothing else** (`WorkflowPlan.publish_intermediates`, off by
default). Intermediates stay in the work dir and the cache store, so what a collect copies back is
what was asked for — and a run that dies before its last step leaves an empty results folder, where
the per-step logs are the only record. `CollectResults` still registers an unpublished file: the
manifest entry is what lets a target name it as an ancestor, and it simply has no file behind it.

**A target whose step reads no sample publishes under `results/references/`**, the same rule a
setup run follows, and collect leaves that folder out unless asked. A template names its built
databases as targets so the run keeps them in the cache, and an engcyc run's results then held
204 GB of databases beside 16 GB of analysis. `WorkflowTask.SampleFreeOrders` is the one
definition, shared by the setup slice, codegen and the virtual runtime.

## Planning

**`group_by` and `batch_size` are two different axes and five files must agree on which is
which.** `group_by` partitions a step's inputs by what arrives on the named requirement's channel — one
item is one key, one key yields one task member holding every item matched to it, which is
what turns a fan-out back into a fan-in. `batch_size` folds N whole keys into one task and
never shards within a key, so a step runs `ceil(<keys> / batch_size)` tasks. Keys are items, not
plan instances: the plan carries one produce instance per dependency however many samples flow
through it, so a step grouped on another step's output has as many keys as that step made files.
`plan_oracle`, `cache_decisions`, `virtual_runtime`, the `TransformInstance` field and
`Orchestrator.groovy::group` each restate that count independently; when the runtime drifted
onto the other reading it did not fail — it silently handed a collecting transform one item,
and ppanggolin clustered a single genome. Both axes reach the protocol through
`context.AsBatch()`.

**A variadic requirement is expanded before the solver sees it, one ordinary slot per member,
and a contract may declare several.** A target names one member set per variadic requirement,
by type. Each set fills the one requirement that all its members are, and a set that fits none
or two is refused. A target names types and the planner picks the contract, so a protocol's
input name is not something a target could name.

**Every product of a specialization carries one combined token, never one token per set.** The
token is `members:` plus the sorted member list of each set, joined by `|`. With one token per
set, a product of sets A and B is a subtype of a target that names A alone, and a case that
asks for both is satisfied by the wrong step without an error. The specialized `members`
follow the bare contract's `variadics` order, and three readers rely on it: the bootstrap's
member map, a `v4` step's `sets` and a direct run's input binding. A one-set contract keeps the
`v3` step and the `set` target key, so an older reader still reads it.

**A contract whose every variadic requirement declares a default is specialized once, and a set
named for its product withholds that default from the whole case.** The default specialization
carries the token a target naming the same sets would carry, so such a target reuses it as one
step. It fills any target or intermediate that names no set, which is what lets a variadic
contract run mid-plan. Within a case that names a set for a product, every default that makes
that product is dropped. Otherwise an unnamed consumer of the same product, such as a summary
beside named bins, can bind the default instead and pull its members into the plan unasked. A
named set for one requirement takes the defaults for the others.

**The Dependency is the stable key, and every lookup that spans a stage uses it.** An Endpoint
mutates while the solver merges timelines and a DataInstance's hash changes when its dtype is
remapped, so either one keys a map that is correct when written and wrong when read; a
Dependency is created once with its Transform and never changes.

**A plan slot holds an archetype, not the runtime multiplicity.** A collecting step's
`step.dependency_map[dep]` carries *one* instance standing for however many the fan-out above
produces; only `group_by_instances` counts keys. Anything reading a slot's length as "how many
items this key receives" is wrong in the direction that hurts — it tells the runtime a key is
already whole and the group ships with one item.

**A group leaves early only on counts the data carries, never on a count from the plan.** The
plan cannot know how many files a member delivers: a glob output yields however many files the
tool wrote, and an optional branch yields none. `_post` therefore appends one level
`[stream, post, by, n, i]` to each item's reserved `SIBS` chain: the post that delivered it, the
producing member's `group_by` key, the number of files that member delivered into the slot, and
the item's ordinal. A member inherits its by-item's chain, so the chain records every fan-out
between a group key and the item, through any number of steps and merged producers. A key
leaves once its items cover the whole tree below it:

1. Every post on the routes from the stream back to the key delivered.
2. Each post's level carries one `n`.
3. The ordinals at every level are exactly `0..n-1`.

A route also ends at a post grouped by an ancestor of the key. An example is assembly stats
grouped by the read set, joined on the assembly. Such an item must carry exactly one hash of
that ancestor. A key value carries every ancestor hash it descends from, and so does every item
made from it. So a key value that reached two ancestor members, as a coassembly reaches one
member per read set, marks each of their items with both hashes. Those items wait for close.
Without that check, the first read set's item would release the coassembly, and the next one
would arrive for a key that already left.

A route that crosses a post with no `group_by`, such as a given or a step with no inputs, has no
count to check, so its keys wait for the stream to close. The close flush is unconditional,
because `errorStrategy 'ignore'` drops a task whose chain then never completes. `SIBS` is
stripped before PROV and publish, so it never reaches a member key or a manifest. A cache hit
needs no special case: the `_cached` twin posts through the same `_post` after `mixOuts`, and a
member runs in exactly one of the two. `tests/metasmith/e2e/nextflow/test_release_spec.py`
states this contract black-box on host Nextflow. Change a rule there first.

**A fork group a task left unwritten counts as delivered.** Without a record, a route through
that group never delivers, and its keys wait for close. The bootstrap therefore writes one empty
`.~0.` marker (`payload.ZERO_MARK`) under each reached group the task did not write. `_post`
drops the marker and records a zero post for that node and its cases. `_whole` accepts an
absent post when a zero post covers the same root hash, the same chain prefix and every case the
post owes the key. The marker name and `Orchestrator.ZERO_MARK` must agree, which
`test_wire_version_sync.py` pins. B20 in `test_release_spec.py` pins the release.

**A second file where the data promised one is a crash, not a late member.** A chain level and
a parent item's hash each name exactly one file. `LineageViolation` names the stream when a
second distinct file arrives under one release path or one parent hash, and when an item
arrives for a key that already left. An exact duplicate is dropped, since it adds nothing. A
file's identity includes its member's cache key, so no workflow codegen emits reaches these
states. They are assertions, and no test drives them.

**The registries the routes are read from are complete only after `o.seal()`.** The
workflow body writes `group_by_of` and `posts_of`, and data flow reads them. Nextflow
starts data flow only after the body returns, through the igniters in
`Session.fireDataflowNetwork`. Codegen therefore ends the body with `o.seal()`. A read before
the seal throws, and so does a write after it. **CAUTION** An already-bound channel such as
`Channel.value` can flow during the body. A given carries no stamp and never reads the
registries, but an `o.post` over a bound channel would read them early and throw. Codegen emits
no such post.

**That index is captured from a file beside the outputs, which survives only if it is copied
back.** Each task appends its lineage to `.command.metadata` in the current directory and
`promote` scans the work tree for it. Under `scratch` the current directory is node-local and
Nextflow copies back only the declared outputs plus `.command.{out,err,trace}` — the metadata
file is neither, so it dies with the scratch directory and every shard of that run is stored
with no ancestry. Twelve field runs produced 88 tasks and zero metadata files. The generated
script therefore resolves its own work directory from `$0` — absolute because of how the
launcher invokes it, and the only handle there is, since `task.workDir` is null at render time
and `NXF_TASK_WORKDIR` is exported *after* the chdir into scratch — and copies the file there
before the step runs. That copy is deliberately non-fatal: a miss costs a demoted shard and a
recompute, never a wrong result.

**A task's index arrives shared across every one of its output channels and must never be
written to.** A process declaring N output tuples binds the *same* map object to all N, and
each output channel is a separate dataflow operator on its own thread, so an in-place edit is N
threads writing one unsynchronised map — which does not fail loudly, it yields an emptied copy
and a product that reaches the next join with no ancestry at all. The sharing is Nextflow's,
decided before anything here loads, and cannot be fixed from this side; the writer can be.
`stripReserved` filters into a fresh map rather than deleting in place, and `_post`'s
`[:] + index` is where each stream stops sharing — so nothing inserted between the process call
and `_debatch` may write to an index, a safety that is positional rather than structural.
`test_the_streams_own_their_index_only_after_post` pins both halves on `identityHashCode`, so a
Nextflow that stops sharing announces itself there instead of leaving this paragraph quietly
false. The copy is shallow on purpose: value lists stay shared by reference across descendant
indexes, and no production path mutates one.

**A joined item must carry the key it is declared to descend from, and `group()` raises when one
does not.** Under `DESCENDANT_OF_BY` that is the by-key on the stream. Under `PARENT_OF_BY` it is
the parent's key on the by-stream. Absent and empty-list are the same defect; the empty list is the worse one, because the
loop over it iterates zero times and used to leave no trace at all. The alternative to raising is
invisible: a dropped item makes the join emit nothing, an empty channel is not an error in
Nextflow, and the DAG simply ends early with every submitted task at exit 0 — a task that is
never created cannot fail, so no `errorStrategy` and no failure count can see it. Two production
runs lost days to exactly that, one truncating a nine-step workflow after seven, and in both the
only record was a dispatch-log row nothing reads. A guard at a producer closes only that
producer's route, and this one does not have to be re-derived for the next producer. `SIBLING`
only logs, because an item may legitimately relate to the by-stream through a shared ancestor
other than the one the join buckets on.

**A `SIBLING` join buckets on one shared ancestor and filters on every nearest one.** A
reference every sample was built against is as near a shared ancestor as the sample itself, so
a join on the reference alone hands each member every sample's items. The member keeps only the items
that share a hash with the by-item on every nearest shared ancestor, which makes any bucket
correct. The bucket prefers the stream producer's `group_by` key, because that is the key its
stamps name and so the only one it can leave early on. A by-item is matched once, over the
union of its bucket hashes, so a coassembly that carries every sample's hash yields one member
rather than one partial member per sample.

**A `PARENT_OF_BY` join gives each member every parent item its by-item names.** A per-sample
product names one sample, and a coassembly names every sample it was built from. The join
therefore matches each hash in the by-item's list, never the list as a whole: a coassembly's
whole list equals no single parent's, and a join on it emitted nothing. A parent item's hash is
its identity, so the member leaves once every hash it names arrived, with no chain to check.

**Two grouped slots are paired by ancestry, never by position.** A collecting step receives
each slot as an independently accumulated, independently deduped list in task-arrival order, so
`InputGroup(a)[i]` and `InputGroup(b)[i]` are related only by luck, and the lists can differ in
length when a producer is dropped. `context.SourceOf(path, dep)` answers which item of `dep` a
given item descends from. It returns `None` when uncaptured or unrelated and **raises** on more
than one match: a produced file's index is its producing *task's*, so the answer is exact only
when that task had one ancestor at that slot, and picking the first would be the mislabelling
this exists to remove. Two slots of one dtype share a channel and are refused outright, because
the wire genuinely cannot tell them apart — `Dependency.key` is a function of the property set,
so they have already collapsed in every dict by the time anything asks.

Three things make that work and are easy to break. The per-item maps ride the index under a
reserved key so channel tuple arity never changes; they are stripped where the batch is undone,
or they propagate into every descendant index forever; and the slot→channel mapping is
**emitted by the compiler, never re-derived**, since the name comes from `get_archetype` whose
merge decisions are compile-time state bootstrap does not have. A codegen gate drops parent-refs
from *every* row of an input unless all of them have an in-workflow parent, so one unparented
row silently zeroes provenance for the whole set — it warns, and that warning is the first thing
to check when `SourceOf` returns `None` for everything.

**The wire carries one lineage map per batch member, not one per task.** `LinPayload.entries`
is a list mirroring the indexes `Orchestrator._collateBatch` builds; collapsing it to a single
map costs every member after the first, silently, with the unread files still staged.
`LIN_PAYLOAD_VERSION` and the Groovy emitter must move together — the emitter interpolates the
constant rather than restating it, because as two literals they desynced and failed every
containerized task while the fast suite stayed green.

**A plan is a list of cases handed to one solve.** A case (`Spec` in `agents/spec.py`) is one
ordinary request: an input library, a sample type, the inputs it reads (`input_paths`), shared
inputs and targets. `Plan(cases, transform_libraries, resource_libraries)` is the only door
through to `WorkflowPlan.Generate`, and `Agent.GenerateWorkflow` reaches the same `plan_views`.
Transform and resource libraries belong to the plan, because one solve draws on one tool pool.
The GUI's `request.yml` and a template's `spec.yml` both hold `cases`. A record without `cases`
reads as one case (`case_records`), which keeps requests and templates written before cases
valid. A single case keeps the name `case`, so its plan stages byte-identical to the plan from
before cases existed.

**CAUTION** Each case picks its tools on its own. Steps merge only where two cases bind the same
transform to inputs of the same types. A short-read case and a hybrid case therefore share read
QC but run DAS Tool twice, once over each assembly type.

**`DEFERRED` is a path that is not known yet** (`models/paths.py`) — it plans, and refuses at
stage, which is what lets a template ship without its author's absolute paths. Three properties
are load-bearing. It is **absolute**, under a reserved root, because `ops.data.repoint_item`
reads `is_absolute()` as "not library-owned". It is **minted once and persisted**, because
identity derives from path and re-minting on load would give the same spec a different task key
every time. And it is a value, not a flag — nothing downstream tests for a sentinel.

**A sample type branches a plan. It is not a precondition for one.**
`plan_workflow(sample_type=None)` plans the library as it stands, one sample holding
everything. Naming a type splits it into one run per item of that type. The GUI always passes
`None`, so it funnels inputs into cases by `input_paths` (row references) instead. A sample is
its index item, the item's descendants, its ancestors, and the ancestors' other descendants that
no other sample's subtree claims. A study item parenting several samples is therefore shared
context in each of them, not a merge. An item that no lineage links to the index lands in no
sample, and the planner never sees it though it is still staged. List it in
`shared_input_paths`.

**Each case is solved alone, because one joint solve cannot be trusted to cover several.** A
`Case` is a group of samples of one given shape with its own target. The solver forks one
timeline per case, but its frontier blacklist (`frontier_sigs`, `mcts.rs`) is one set across all
timelines, so a joint solve can starve a case while the reply still says `complete`.
`case_merge.PlanCases` therefore runs one solve per case, and the witness checks each one. The
merged plan has no witness. Its only guard is `_Merge.problems`, which requires every slot a case
reads to have exactly one source for that case, and a plan that fails it is refused with the
samples named in `dropped_samples`.

**`cached_solve.yml` is a cache, not a lock.** `Template.Plan` keeps each solve beside the
`spec.yml` it came from. The spec stays the source of truth, and deleting the file is always safe.
A saved solve is used whenever it satisfies the actual inputs, so a more specific or more general
type still fits, and a library that gains a transform does not displace a plan that still passes.
The cost is that a better route goes unused until somebody asks for a fresh solve. An input that
could fill two places solves again, because the witness would also pass the plan with the two
swapped.

The witness covers the rebuilt plan and leaves three things to `solve_cache.py`:

- It does not check fork pins, so the cache matches them itself.
- `Transform.key` omits the lineage between a transform's slots, so the cache has its own contract
  digest.
- Products are not stored. The witness holds a product to exactly its step's inputs and their
  parents, so the loader derives them.

**CAUTION** The rebuilt plan must go through `decode_plan`. `case_merge` tells slots apart by object
identity, and a plan built from each transform's own slots is valid but stages other step ids,
which loses every earlier result.

**A fork outcome is a case, pushed onto the same stack as the declared ones.** `PlanCases` pops
cases from a stack seeded with the declared cases, first declared on top, and merges each solved
plan at once. Each fork in a solved plan that the case did not pin pushes one case per other
group. A pushed case keeps its root's givens and samples, and its pins name the group it plans
for. It starts from its parent's steps up to the fork, which the solver replays and keeps. Its
guide is every step of the parent and the aggregate that no fork's outcome conditions, and the
guide only biases where the search looks. A declared case solves with neither, so its plan does
not depend on declaration order. If any case has no route, the whole plan is
refused, and a `fork_branch` hint names the fork and its group. Pushed cases take their root's
name wherever a case name reaches the runtime, so the runtime never sees an outcome as a case.

**Each group of a fork posts its own stream.** The solver's endpoints compare equal across a
fork's groups, so `_by_outcome` gives each fork product an identity per group before the merge.
`_joins_outcomes` refuses a join that puts two groups of one fork in one stream class. A step
that reads a product two groups share is therefore placed once per group, and a sample that
wrote both groups reaches it through two pointers to one file. Without this, every consumer of a
shared product runs for every outcome that writes it. `WorkflowStep.groups` records each
product's group, and codegen, cache decisions and the bootstrap read products through
`ProductsOf`.

**The bootstrap checks what a fork task wrote.** A fork names its products outside every output
glob. After the tool runs, `point_fork_groups` fails the task unless each manifest entry equals
one declared group, each named file exists, and each product names one path. It then points
each written group at the files under that group's name, as a rename and then hard links.
Promotion refuses a branch missing one of its slots.

**A case's step joins an existing step only while every case keeps one source per slot.** The
merge walks the cases in declared order and each plan in step order. A step joins the first node
with the same transform and slots that does not serve its case yet, and an exact stream match
wins over a node whose slots merely hold the same types. A join unions each slot's sources into
one *stream class*, which is how a short-read assembler and a hybrid assembler feed one viral-ID
step. The merge undoes a join that gives a case two sources in one class, or that pools
different per-case givens into a slot unrelated to the group-by input. **CAUTION** Declared case
order is the tie-break, so reordering the cases can change which steps pool.

**Codegen and `plan.streams` must name a stream the same way.** Codegen names every stream by its
class representative, the earliest member. Two producers of one class post under `_<s>_1` and
`_<s>_2` and meet in `o.mix`, and each keeps its own dtype for its output globs. The step meta's
`slot_channels` holds the stream name too, because the member key reads it. A single-case plan
with no fork has no classes and stages byte-identical text, which `cache/test_template_golden.py` pins.

**Every item carries the cases it serves under the reserved `CASES` key, and an untagged item
serves every case.** `postIn` tags a given from the `cases` map in the given-lineage file.
`o.cases(stream, S)` keeps the items of a step's cases S and narrows their tags. A member serves
the cases that every one of its slots still serves. Only a *lane slot*, one that the served cases
read from different producers, splits a member per case. Splitting every slot would split the
pooled vOTU table into one table per case. A lane split is why a read set two cases share runs
each assembler's lane once and never hands a step both assemblies.

**Early release counts only the posts that serve a key's cases.** `_countPost` records the cases
of each post, and `_whole` skips a post that serves none of the key's cases. The member case sets
of each remaining post must partition the cases it owes the key exactly. A chain level carries
the member's cases as a sixth element, so two members made from one by-item stay apart in the
release registry. A given post into a mixed stream blocks only the keys of its own cases.
`test_release_spec.py` pins these rules with B17 to B19.

**A run's cases stay out of the cache.** A shard serves every later run that hits it, and those
runs may group the same product under other cases. So the promote record, the trace event and
the hit-log line carry a member's cases, and the shard and the member key never do.
`CollectResults` copies them into the results library's per-item `cases` map, and `given.csv`
gains a `cases` column for multi-case runs only.

**Planning is not reentrant, and the lock lives at the mutation.** `TransformInstance.Load`
imports by bare module name, mutates `sys.path`, calls `importlib.reload` and returns through a
*class* attribute — all process-global — so it takes a class-level lock and inserts/removes its
own `sys.path` entry rather than snapshotting the list. Callers still serialise around it, but
one import's correctness no longer depends on every caller remembering. Two failure modes taught
that: the loud one is `spec not found for the module`, and the quiet one is a
snapshot-and-restore putting a concurrent load's entry back **permanently** — nothing fails,
every later import scans more directories, and a day-old server plans an order of magnitude
slower. Pinned by
`tests/metasmith/unit/test_transform_load_is_serialised.py`.

Every transform file opens with `ResolveParentLibrary(__file__)`, so a library's load re-enters
it once per transform. Without the per-root cache behind that call, loading the standard library
re-read the manifest once per transform, which cost several times what planning did. The cache is keyed on a
`scandir` signature, so a transform edited between two plans in one process is not served stale.

## Execution

**`RunWorkflow` is fire-and-forget.** The agent shell launches Nextflow under `nohup … &` and
returns when the launch script exits. Any script going straight to `GetResultSource` races past
the run and crashes on a missing results directory. The contract is a sentinel line in the run's
agent log, which `metasmith workflow wait` blocks on. Poll for it; do not sleep and hope.

**A container step's exit code has two sources, and the marker is the weaker one.** Every
container command is wrapped in a generated bounce script (`_metasmith/.bounce.<key>`) whose EXIT
trap records the status to a marker file the host reads back. A transform is free to change
directory, and several in the standard library do, so the marker is written to its **absolute**
path under the container workdir and the trap ends on `exit $?` — a relative marker follows the
`cd`, and a landing directory the task uid cannot write turns the trap's own failure into the
script's status, so a step that succeeded reports failure. The container's own exit status from
the launching shell is the source of truth; the marker refines it. A marker that cannot be read
means the script never reached its trap, and that is reported as such: conflating it with a
command that returned 1 is what once made a succeeded step and a failed one indistinguishable.

**Nextflow exits 0 on a run whose steps were ignored, so the agent log is where the difference
lives.** The presets end their `errorStrategy` in `ignore` on purpose — one dead annotator must
not destroy an eleven-sample run — and `workflow.failOnIgnore` stays false for the same reason.
The driver therefore reads the trace itself and ends the run on one of two sentinel lines,
`AgentPaths.RUN_DONE_SENTINEL` or `RUN_FAILED_SENTINEL`. `WaitForWorkflow` counts both and the
GUI's watcher maps them to a run state. A driver that emitted only the done sentinel would report
a run completed with its products missing, which is what a user reads as "finished".

**A retry escalates only what the exit code names, and never past the site's ceiling.** The
scheduler presets retry on four exit codes and on a lost node, up to `params.process.tries`. Every
other failure is deterministic, so a second slot would only repeat it.

- **137 or 125 (out of memory):** double the memory.
- **140 (time limit):** double the time.
- **143 or a lost node:** retry unchanged.

Each rung reads the previous attempt's trace, so a per-step override is the first rung and
escalates from there. `maxMemory` and `maxDuration` clamp every rung, the override included,
because Slurm refuses a job over the site's limits at submit and an ignored refusal wedges the
run. `maxRetries` is 99 so that `errorStrategy` owns the limit. A preset key that is not a closure
is fixed when the config is read, before the params file merges, so the launch appends a literal
block for those keys (`array`, the local executor's size) instead of reading them from `params`.

**Everything written after Nextflow exits depends on the driver surviving, so lineage is also
written while it runs.** `trace.jsonl` and `results/_metadata` are written once, after the exit,
and a driver killed by a signal writes neither. The lineage report (`lineage.csv` and
`lineage_parents.csv` in the run's log dir) is rebuilt on a tick from what each task leaves as it
finishes: its `.command.cache`, the hit log and the shard manifests the hit log names. It is a
reader and never a source of truth. Nothing reads it back, so a wrong row cannot change what a run
computes, caches or collects. Each post-run step is guarded on its own, and any failure among them
ends the run on `RUN_FAILED_SENTINEL` naming the step. Before that guard, one raising step skipped
every later step and the sentinel with them, and the watcher could only say "errored".

**A run is a process group and a token.** `start.sh` backgrounds the driver under `set -m`, so
the whole run descends from one process group, and exports `METASMITH_RUN=<task_key>.<timestamp>`,
which every descendant inherits, docker tool containers carry as the `msm.run` label and
apptainer's `--cleanenv` has put back explicitly. Both are written beside `PID.lock` as
`RUN.pgid` and `RUN.token`. The group is the cheap handle; the token is the backstop, because it
survives a `setsid` out of the group and cannot be shed. `metasmith workflow ps` reports what a
run still has running on its agent and `workflow reap` reclaims it.

**Cancel is a ladder, and reports what it did not achieve.** Removing `PID.lock` makes the
driver's supervisor TERM Nextflow's *own* process group — a second group, so the driver survives
to snapshot logs and promote the cache — and that TERM is given a real window, because Nextflow's
shutdown hook is what reaches `bin/scancel` for grid jobs. Then a group KILL, then a reap.
`CancelWorkflow` returns `{stopped, survived, rung}`; a run with survivors is recorded
`cancelling`, never `cancelled`. On SLURM the guarantee stops at Nextflow's own shutdown, which
is deliberate: a cancelled job dies with its allocation.

**`Source.Parse` must be a fixed point on its own output**, because anything storing an agent
home re-parses it on the next save. It was not: `SshSource` renders `ssh://host:path` while
`Parse` read the `:` as part of the host, so a remote home grew a colon per save until nothing
could reach it. Pinned by `tests/metasmith/unit/test_source_parse.py`.

**A run is probed on the host that launched it.** A cluster's login nodes sit behind one name,
and each has its own process table and its own `/tmp`. The launcher writes `RUN.host`, and
liveness, cancel and reap hop there over `ssh` from wherever the connection landed. A probe that
gets no answer reads as unknown and the wait keeps polling. Reading it as gone reported live runs
as errored, and the GUI then marked them failed. **CAUTION** The hop must not read standard input
(`ssh -n`). A script fed to `bash` on stdin, as a live shell sends it, otherwise loses every line
after the hop.

**The remote dev overlay delivers CODE, not DEPENDENCIES.** It binds the pinned engine over the
agent image's `site-packages`, which is what lets an old base tag run a new engine — until the
engine gains a third-party import the image's env lacks. Adding `cbor2` was enough: on the older
tag every task died *after* staging, so the first sign was a queued job failing. A new dependency
in `envs/metasmith/base.yml` means the site's base tag has to move too.

**The overlay is two artifacts that must hold one tree.** The bootstrap stages the tarball onto
each node and binds the tree directly where it cannot, so a tarball and a tree that disagree run
two engines inside one job. `agent dev-overlay` builds both from one archive and swaps them in
only after the extracted tree has every file the archive holds.

**A stage sends the plan, not the library.** Each library ships as an image: its `_metadata/`
whole, plus the manifest entries the plan resolved against and every file the manifest does not
name. The manifest itself is never narrowed — the library key is a hash of it, and that key names
the staged directory, prefixes every packed `DataInstance` and appears in every step's transform
reference — so the prune is expressed as a *subtraction* of unused entries rather than a selection
of used ones. That is also what keeps it correct: `build` excludes `_`-prefixed files from the
manifest, and several of those are helper scripts their neighbours copy out by `__file__`, so a
selection would drop a runtime dependency with nothing to say so. The mask comes from
`plan.given`, the steps' transforms and the ancestor closure of both, which crosses libraries
because a parent entry names the library it lives in.

**Local transfers.** `Logistics` copies local→local in process — plain files, symlinks and trees
of those — and hands everything else to `rsync -auP`. The split is about **latency, not
throughput**: rsync's process spawn dwarfs the work itself on the metadata trees staging actually
moves, so a plan copying three of them spent most of its time waiting. Two rules
keep the fast path honest: it **surveys before it writes**, so a tree it will not claim is handed
over untouched rather than half-copied; and every file is written aside and `os.replace`d into
position, because an interrupted plain copy leaves a truncated file whose mtime is *newer* than
the source, which `-u` then skips forever.

**Bounding a hung agent is about silence, not elapsed time.** Everything metasmith does on an
agent goes through one bash subprocess returning on a marker line, so a host that stops answering
holds the calling thread for the life of the process. A large stage legitimately takes an hour and
a wedged one can fail in a minute, so the question is whether the far end is still emitting.
`LiveShell.Exec(idle_timeout=)` answers it and **raises**, naming the step, unlike the wall-clock
`timeout` which returns `None` that nobody checks. Two things make it work: the mark is taken on
the **raw read, before the line split**, because `rsync -P` redraws one line with carriage returns
and may not complete a line for minutes; and that output exists only because the shell is a
**pty** — route transfers through a plain pipe and the bound goes blind. The `curl` arm is exempt
for the inverse reason: under `--silent`, no output is not evidence of anything. The connect is
deliberately unbounded this way so someone can type a key passphrase, carrying
`-o ConnectTimeout` instead. A timed-out command still runs on the far end with a marker nobody
will claim, so dispose its shell rather than reusing it.

**Path translation** lives entirely in `src/metasmith/models/paths.py`. Never use raw
`str.replace` or a regex on a path root — those silently corrupt (`/msm_home_old_backup` is not
`/msm_home`) or misidentify; for shell-script content use `reroot_in_text`, which matches only at
segment boundaries. The container is **dual-bound**: the host scope dir lands at both `WORK_ROOT`
and `HOME_ROOT`, and Nextflow may resolve a work dir through either, so anything mapping a cwd
back to the host must check both prefixes.

**Anything codegen writes into the workflow graph must be in container coordinates**, because
channel values become the FILES manifest and are read back inside the per-step bootstrap
container, which mounts `WORK_ROOT`, `HOME_ROOT` and whatever `.command.binds` declares and
nothing else. The Nextflow head is not the reader and holds a bind the per-step container lacks,
so a host-spelled address stages fine and fails one process later, reported as a missing input.
Filesystem work at compile time stays in the host view; only the *emitted* literal goes through
`PathMap`. This holds for host-side targets too — `bin/sbatch` translates the two roots outward
before submitting. `publishDir` is the single deliberate exception.
`ContractRuntime.check_emitted_addresses` fails a test when a producer breaks this; every
`NextflowGenContext` in the suite except `tests/metasmith/cache/test_codegen.py` collapses
`external_home` onto `HOME_ROOT`, which is why the bug it pins stayed invisible so long.

**Apptainer: materialising is try-then-fall-back.** An unprivileged user cannot mount squashfs in
the kernel, so without the setuid `starter-suid` a single-file image is served by a userspace FUSE
reader apptainer spawns for itself. That works, and metasmith no longer probes the host to choose:
the old version-and-setuid probe predicted wrong in both directions. `MakeMaterialiseCommand` —
used by both the agent image and tool images, so the two cannot disagree — attempts
`apptainer pull`, then `apptainer build --mksquashfs-args "-no-fragments"`, then an unpacked
sandbox. **micb0 is why there is a third rung:** apptainer ships mksquashfs 4.7.5 in its private
libexec, which segfaults (exit 139) on a plain pull of the metasmith image, while the working 4.5
at system level is unreachable because apptainer always prepends its own libexec to the search
path. `-no-fragments` builds the same image for slightly more bytes, but only `build` accepts
mksquashfs arguments, so the retry is a different command rather than the same one with a flag. Each arm clears its own partial output first: a half-written SIF still satisfies the
existence test the run command checks. The unpacked sandbox is the genuinely FUSE-free option and by far
the most expensive, in both bytes and inodes.

`Rootfs` (`auto` | `sif` | `sandbox`) is the manual override, declared at `Agent.Deploy` for the
host's standing tendency and at `StageWorkflow` for one task's steps; precedence falls out of
absence. The stage-time override reaches *tool* images only — the agent's own image is settled at
deploy. A forced mode must be forced in **three** places or it is advisory: the fallback chain,
the already-materialised test, and the run command's choice of artifact. Missing the last two is
exactly how the old host-level override was inert — a leftover `.sandbox` satisfied an
either-test, materialising was skipped, and a "forced sif" run was quietly a sandbox run. Under
`auto` a sandbox on disk is **not** a leftover to tidy: it is the record that a pull and a build
both failed here, so it sticks until `Deploy(assertive=True)` clears the store. The store root is
one point of control, expanded on the *execution* host so fetch, build and exec agree.

**Docker materialises unconditionally.** `docker run`'s pull policy is "only if the tag is
absent", so without an explicit pull a stale or broken image already under a tag is trusted
forever with no freshness check. The pull falls back to whatever is cached locally only when the
registry is unreachable, so a never-pushed dev image still works. This is not gated behind
`assertive`, which means the narrower "redo relay extraction". `DeployFromContainer` separately
verifies the extracted relay binary's magic bytes and size, so a stub or corrupted relay fails
precisely instead of as a bare missing-file assertion later.

**CAUTION** The agent image runs on the host's own architecture, and tool images run as
`linux/amd64`. The agent's JVM can freeze under Rosetta when it starts many tasks at once, so a
Mac needs the arm64 agent image. Most tool images exist only for amd64.

**Preparing a host is a run, never part of a launch.** Tool images materialise inside the first
task that needs one. That is right on a connected cluster and impossible on a compute node with no
route to a registry. A launch therefore only reports what the image store lacks, and a setup run
fills it. A mamba or native agent has no store. `SetupEnvironment` builds its tool conda envs from
the library's per-tool recipes instead, read off the stage-time env manifest. A tool whose env
resource carries no `conda:` entry is reported by name, never guessed at.

**A setup run prepares an agent before the real run.** `SetupWorkflow` runs a slice of the full
plan: the steps whose inputs trace to no sample. Their products land in the agent's cache, and the
real run serves them as hits. Two things must hold for those hits.

- **The slice keeps the solved steps.** A fresh solve could choose another producer or env,
  and its keys would miss. A member key hashes the transform, its protocol source and its
  inputs' lineage, never the task key or a step's position.
- **The setup run and the real run use one agent home and one resource library record.** A new
  home has an empty cache, and a rebuilt library moves its leaf ids.

**A container agent's setup run pulls its images as steps.** `setup_subplan` puts one
`pullContainer` step per tool image of the full plan in front of the slice. It builds them after
the solve, and no sliced step consumes their products, so no sliced key moves. Three rules keep
them correct.

- **A step that reads an env waits for that env's pull.** Codegen passes the env stream through
  `Orchestrator.after`, which holds items without touching an index. A compute node with no
  registry route then never starts before its image is in the store.
- **A failed pull stops the run.** The preset's `xlocalx` block retries a local step once and then
  ignores it, and an ignored pull would leave its waiting steps unstarted in a run that ends green.
  The pull's `withName` block outranks it with `finish`.
- **A pull is never cached or resumed.** Only the store knows an image is still there. A present
  image costs one artifact-and-stamp test, the one `MaterialiseImage` shares with every task.

A setup run publishes under `references/` and `envs/`. An `envs/` entry is a record of where the
image lies in the store, never the image, because the store can sit on another filesystem.

**A download contract declares `download_size`.** `SetupFootprint` sums it over the slice's local
steps into the line the GUI plan and the CLI show before a setup starts. The loader strips that
line before it hashes a transform's source, so a corrected estimate never moves a cache key.

**CAUTION** The bootstrap and the runner find step N at `steps[N-1]`. The slice is therefore
renumbered from one, on copies of the steps. A slice that kept the full plan's numbers ran the
wrong transform at every step after the first gap.

**Nextflow is pinned**, and the pinned line's strict syntax parser is on by default: generated `.nf`
and `Orchestrator.groovy` must avoid single-element parenthesized assignment and range-based for
loops. Multi-element destructures and `for (x : collection)` are fine. **Upstream
`nextflow-io/nextflow#6757` is open**: `Duration(long)` asserts non-negative, so under wall-clock
skew (WSL2, an NTP step) `invokeOnComplete()` throws and the JVM exits non-zero *after* the
workflow body succeeded and manifests are on disk. Production absorbs it; tests go through
`_assert_nxf_ok`, which detects it, warns and proceeds. A Groovy `metaClass` override was tried
and abandoned — the caller is `@CompileStatic`, so meta-dispatch is not intercepted. Test-side
only: interpolating a Map inside a `.view {}` closure makes Groovy's `formatMap` race concurrent
operators sharing that Map; render a non-Map field. `Orchestrator`'s shared maps are concurrent
types despite `synchronized` methods, because the collections leak to operator callbacks.

**A transform declares GPU need in the only unit it can honestly know — total VRAM — plus whether
the need is hard; the site declares its cards.** Whether 40 GB is one A100, a MIG slice or two
cards is a fact about the host, so the Slurm preset lists them in `params.gpus` and a fixed
`withLabel: 'xgpux'` block picks per step, the way cpus and memory are static config. Codegen puts
`ext.gpuMemoryGB` and `ext.gpuRequired` on each GPU step's process; the block takes the smallest
card that holds the ask, and past the largest whole card ceil(ask / memory) whole cards. With
`params.gpus` empty an OPTIONAL step falls back to the plain CPU options. `RunWorkflow`
**refuses before launching** when a REQUIRED step meets a scheduler preset with no `params.gpus`,
because the alternative is a task that fails inside Slurm. The preset ships with the list commented
out, so the default is CPU only. Inside a protocol, `DeclaredGpus()` and `DetectGpus()` answer
different questions — what the step asked for, and what was got — and detection probes the
execution host through the relay so it stays honest under a partial allocation or a MIG slice. The
runtime's GPU switch is added automatically and in the right dialect **only when a device is
actually detected**, not merely declared, because `docker run --gpus all` fails outright on a
CPU-only host and would turn an OPTIONAL step's graceful fallback into a dead task. **WSL2** needs
`gpu_args` to bind `/usr/lib/wsl` and set `LD_LIBRARY_PATH`, since apptainer's `--nv` injects
`nvidia-smi` but misses the driver stack.

**Resource overrides at run time** retarget per-process cpus/memory/duration without re-staging.
The **key's type is the selector's scope**: an `int` is a step position, a `str` is a transform
name matching every step running it. Nothing about a key spelled `3` says which was meant, so
anything arriving over a wire with only string keys — JSON, hence the GUI — must cast before it
reaches ops. The precedence rule is not "exact beats regex", since Nextflow does not apply
specificity across config sources; it is **per-directive last-defined wins**, where last means the
later `-config` flag. Keeping overrides in the *second* file is also what keeps per-task hashing
stable across runs with different overrides. When an override seems dropped, check in order: the
regex actually matches the process name (**case-sensitive** Java regexes); no Groovy parse error
killed the include; no third config layer loaded after; and `sacct` `ReqCPUS`/`ReqMem`, since
`Alloc*` reflects partition rounding rather than the request. Local-executor caps reject asks
exceeding host memory *before* the run, which looks like a dropped override and is not.

## Task cache and lineage

**The cache unit is one group member's invocation, and its identity is provenance, not bytes.**
A member is one entry of a step's batch on the Nextflow channel: one `by` item with the files
its other slots joined to it. Its key is the transform key, the lineage signature, and the sorted
own-ids of every file it consumed per slot, canonical-CBOR encoded and blake3-32 multihashed.
Nothing about the output participates. The ids come off the member's `PROV`, so a member whose
`PROV` is missing or whose items lack an own-id is uncacheable and keys as `-`. One module,
`caching/invocation.py`, holds the key, the probe and the structural slot id. It imports only
`caching/keys.py` and the standard library. The orchestrator runs it as a subprocess once per
batch (`python -m metasmith.caching.invocation`, JSON on stdin), which costs about 0.07 s of
interpreter start-up per call at any batch width. On by default, with a per-transform opt-out
and the `METASMITH_CACHE=0` kill switch. A helper failure is a miss, never a hit.

**A transform's source text moves the cache and never moves the plan.** Two keys read the same
transform and ask different questions, and confusing them costs a reuse measurement in whichever
direction you guess wrong. `Transform.key` is a digest over the requirement and product
declarations alone, and the plan key is those keys for every step plus the sorted given ids, so
editing a protocol body or a shell command leaves the plan key and the run directory exactly
where they were. `_protocol_source_hash` is a digest over the whole definition file, it moves on
any edit including a comment, and `compute_cache_decisions` folds it into each step's structural
slot ids. So an edited transform busts its own shards and its descendants' and nothing else.
Measured on 0.23.0: a command-string edit and a body edit each moved the source hash and left the
transform key untouched, while adding a requirement moved the transform key. **CAUTION** A plan
key that moves after a transform edit means the edit changed the model, most often the `env::`
requirement that a tool change drags along with the command.

**Leaf ids are stat-addressed** — `multihash("stat" ‖ abspath ‖ mtime_ns)`, one stat whether the
leaf is a file or a 300k-file directory. That is what a transform's own outputs and a staged
library carry. It is no longer what a *given* carries: a plan refuses a given whose identity the
calling process minted, because the absolute path belongs to whichever host ran the stat and a
path nothing can stat used to fall back to a fresh uuid4 per call. Two hosts holding identical
bytes at different paths still do not agree.
`StageWorkflow` re-derives every remaining leaf id on the agent before compiling
(`restat_leaf_ids`) and writes the plan back to `task.yml`, because `CollectResults` later joins
the trace against that same plan. A change below the top node is invisible by construction, and
`msm data invalidate` is the lever for it: it moves the mtime forward and re-mints through the
same formula, so client and agent still agree. Invalidate refuses an imported item and says to
import again, because an assigned identity has nothing to re-derive.

**A copied input keeps the id of the file it was copied from.** A client staging to an ssh agent
copies each absolute input the agent host lacks to `<home>/inputs/<its local path>` and writes
the mapping to `relocated.yml` beside `task.yml`. The manifest keeps the original path, so the
library key and the task key do not move. `WorkflowTask.Load` hands the mapping to every data
library, and `ResolvePath` answers with the copy, so codegen, binds and `CollectResults` all read
the agent's path. `restat_leaf_ids` treats a relocated input as client-owned. Re-deriving it would
mint an id from the copy's path and mtime, and every rerun through a copy would then miss what a
run on the original banked. The copy goes over the rsync channel staging already uses. Its size
and mtime are checked against the original, because a failed rsync still leaves a file behind.

**A recorded leaf id moves when its file changes.** Each minted leaf keeps a `stamp` beside its id
in the index: the stat, plus a content digest for a small file or directory. A load re-mints a leaf
whose stamp no longer matches, so an edited `.oci` tag misses the cache instead of serving the old
image's results. A small leaf is judged by its bytes alone, so a checkout or copy that only moves
the mtime keeps the id. The stamp is excluded from the library key for the same reason. An index
written before stamps existed keeps its ids, and each id gains a stamp at its next save if it still
re-derives from the file.

**A value item's id is its text.** `AddValue` marks the entry `value` and derives the id from the
bytes and the relative library path, the minted filename that stands for the row. An edit moves
the id, an undo restores it, and the agent derives the same id from its copy. A value item minted
before this keeps its old id until a recipe sync rewrites its text, because one cache miss per
downstream step is too high a price for unchanged data.

**A given's identity is a record, and the plan refuses one that is not.** `_mint_leaf_id` marks
what it invented, `Pack` does not carry the mark, and `CollectSolverInputs` refuses anything that
still carries it — naming `metasmith data import` and the `GivenLibrary` call that replaces the
registration. So the question survives exactly one process: a library that was saved and loaded
again is a record, and a library built here and handed straight to the planner is not.

The test is a mint rather than a pool, and that is the limit of the rule rather than an oversight.
A shipped template's placeholders, the `env` and `containers` libraries, and a DVC-pinned fabfos
reference all carry recorded leaf ids, and none of them is data a pool should hold — so "imported
or nothing" would refuse three categories that are right. What no longer passes is an identity
nobody wrote down. A deferred given is exempt as well: there is nothing at the path yet, and
`StageWorkflow.RefuseIfDeferred` is what catches one that never got a source.

An invalidate and a fork clear the mark after moving an id, because both act on a record the
library already held rather than inventing one, and an invalidate has already refused every path
it could not stat.

**A slot id is structural. It joins a consumer to a producer and carries no inputs.** The
solver folds the samples of one shape into one *unique case*, so a step has one plan instance whatever
the sample count and the per-sample fan-out happens on the channel at run time. A produced slot's
id therefore hashes the transform key, the signature, the slot, the branch, and the slot ids
upstream of it (`given:<dtype>` for a given). It never folds a leaf id or the step's order. Two
runs that reach a transform through the same chain of transforms mint the same slot id, however
their sample sets, step orders, or unrelated steps differ, and the member key then decides the
hit from the ids that member actually consumed. That is what lets sample A hit in run 2 when run
1 computed it beside B and C and run 2 places it beside X and Y through a changed plan. Slot
identity holds that up, and a given cited from the pool is what finally lets it: the identity
underneath was assigned once and does not move with the plan around it.

**The pool is authoritative state, and it dies with the agent home.** An imported identity is
assigned rather than derived, so nothing can rebuild it: re-importing after a loss mints
identities that match none of the shards keyed on the old ones. Three consequences, and all three
arrive silently long after the decision that caused them.

Reuse never crosses a campaign boundary. Every shard a campaign writes on top of its imports dies
when the pool holding them does. And a measurement comparing two batches has to finish inside the
agent home's retention window, or the comparison is lost rather than degraded.

So **where an agent home lives is the decision this rests on.** A home on scratch that is swept
sixty days after creation is a legitimate choice for a campaign that starts and finishes inside
the window, and it is the wrong choice for anything meant to be re-run later.
`metasmith data import` warns once when the pool it is about to create sits under a path whose
name says it is swept, and it warns rather than refuses because that placement is the operator's
call. Nothing recovers a purged pool.

**A database shard outlives a re-solve and dies with the agent home.** A download step consumes
only its tool environment, so its key is stat-addressed on the env files under
`<agent_home>/data/env` — path and mtime. Re-staging and re-solving the same recipe leave those
alone, which is why a second run does not re-fetch five gigabytes. A fresh agent home re-stages
the env files at new paths with new mtimes, so it re-fetches everything; so does any change to a
downloader's protocol source, which is part of the signature.

**A retry finds what the attempt before it fetched through the staging dir.** Nextflow starts a
retry in a fresh work dir, so a partial download left in the old one helps nothing.
`context.StagingDir()` is keyed by the transform name and the member token under the cache root,
so every attempt at one member sees one directory, and `FetchCommand`'s `.part` resume reaches
across retries and across runs on one agent home. Nothing cleans it, so a protocol moves its
product out of it as its last command. A step that fails after that move has already emptied the
staging dir, which is why a fetch step does nothing after it and every content check belongs to
the build step that consumes the fetch. A protocol edit moves the member token, so it starts a
new staging dir and leaves the old one where it was.

**A hit runs as a task, on the local executor.** Nextflow publishes only paths under its own
work directory and drops the rest without a log line, so a shard path on a channel never reaches
`results/`. The emitter therefore writes a twin process `<name>_cached` beside each step:
`executor 'local'`, `cache false`, no container, `cpus = 1`, `memory = '256 MB'`, the same
`output:` block. `Orchestrator.group` collates a batch, asks the helper for each member's key and
shard, stamps `KEY` onto the member, and returns two channels: the misses collated into the real
process, the hits collated into the twin with the shard's `out/` files as values. The twin links
or copies each source into its work dir under the member's position, so publish, trace and
`nxf_tasks.csv` see a completed task and no scheduler saw a job. The twin has no `stub:` block.
Under `-stub` the copy is still its whole job, and a touched stand-in cannot serve a directory
product. `mixOuts` joins the two processes' outputs per branch before `o.post`, so downstream sees
one producer. The resource ceiling reads the twin's resources like any other process.

**A cached directory is hardlinked, not copied.** Promotion and the twin both place a product
with links (`cp -al` for a directory) and copy only when a link fails. A GTDB-sized product
copied at promotion and again on every hit cost about 250 GB of I/O each time. A step that runs
in node-local scratch still copies, because its products sit on another device from the cache. A
transform with large products takes the `noscratch` label, so it runs in its work dir and links.

**A task in node-local scratch reads a copy of each input.** Nextflow stages every input as a
symlink. When the task runs in scratch, the generated script replaces each symlink with a real
copy before `bootstrap`, under the same `$__msm_wd` test that guards the metadata copy. Codegen
decides per slot and leaves a slot linked when its type carries `stage: link`. Bootstrap does not
re-derive that decision. It reads the work-dir path for an input whose staged name is a real file
there, and the source path otherwise. A task outside scratch (the local executor, `xlocalx`,
`xnoscratchx`) reads every input at its source path.

**CAUTION** `stage: link` lives in `DataTypeLibrary.linked`, outside the `Endpoint`, so it moves no
type key and no cache key. The cost is that a library compiled before a type gained the flag
carries the type without it. Codegen therefore asks the freshly compiled transform library as well
as the input's own library. Asking only the input's library copied a 744 GB metabuli reference per
task.

**CAUTION** Two binds of one filesystem share a device and still refuse a link across them with
`EXDEV`. A driver container binds the agent home at its host path and again at `/msm_home`.
Promotion and the twin therefore link through the spelling of the path that shares the cache's
bind. A device comparison alone would call the link possible and then copy.

**CAUTION** A linked product shares its inodes with the cache. A step that edited its input in
place would corrupt the cached member for every later run. Every mount is therefore read-only
unless `ContainerDef.writable_binds` names it. A tool container may write to the work folder,
`TMPDIR`, a staging folder the step asked for, and a mount whose source lies in one of the task's
own folders or is spelled as a shell expression. The probe's size check turns a truncated member
into a miss, but an edit that keeps the size is still served.

The guard has three gaps, so a transform must still never write into an input:

- A step under the mamba runtime or a native agent has no mounts.
- The container that runs the protocol mounts the agent home writable, because promotion writes
  through it.
- An input that lies directly in `TMPDIR` shares its mount, and the writable one wins.

**A product is whatever carries the canonical `<pos>-<item>-<branch>.<token>-<dtype><ext>` name**
— a directory as readily as a file. `<token>` is the tail of the member key, or a lineage hash for
an uncacheable member, so the name is the same in every run that reaches the member. A file's id
hashes the name with `<pos>` replaced by `1`, in `LinPayload.mint_file_id` and in
`Orchestrator._post` alike, so a member's products keep their identity whatever position the
member takes in a batch. Nothing on the promote or the hit path may branch on the declared
extension to decide file from directory: `GetPreferredFileExtension` answers `""` for plenty of
file types, and a directory type can carry one.

**One function writes a pool entry, and it has two halves because a promotion is two writes on
two machines.** `caching/admission.py` is the only code in the tree that resolves a shard, writes
a manifest or computes a size. `write_shard` runs inside the task, on a cluster node with no
business opening the driver's sqlite; `index_shard` runs in the driver once Nextflow has exited;
`admit` is both, for a caller that is one process. A shard is staged as `<key>.<host>.<pid>.tmp`
and renamed onto its final name, and an existing shard wins — two tasks that reached the same key
produced the same thing, and the first one there has readers.

**A shard is always derived from the key and the origin, never from a path a task recorded.** The
two shard rules are both correct and stay distinct: a product shards under a key that folds
`CACHE_KEY_VERSION`, because it is re-derivable and an epoch bump may strand it; an import shards
under `imported/`, outside the epoch, because it may be the user's only copy. Collapsing them
makes an epoch bump destroy imports. Deriving from the key is what removed a real escape: a task
writes `.command.cache` inside its own container, where the cache root is `/msm_home/task_cache`,
and the driver reads that record on the host — so a recorded path stored as `output_root` resolved
absolute, won the join that read it back, and put collection outside the store.

**After the protocol, `promote_members` writes one shard per successful member** — the products
renamed to position `1`, and a manifest with each file's slot id, dtype key, dtype *name*,
`parents` from that member's `PROV`, and the member's `consumes`. A member whose required branch
produced nothing mints no shard. The task then writes one `.command.cache` record beside
`.command.metadata`, one JSON line per member. A hit is decided by the probe alone: a manifest,
every listed file present, each regular file at its recorded size, and no `tombstone` marker. A
condition on a hit belongs in the probe, which reads a manifest every shard already has, never in
the key, where it would strand every shard. `record_run` then reads every
`.command.cache` of the run's session and `_metasmith/cache_hits.jsonl`, appends one trace event
per member, indexes one sqlite row per shard, and copies the producing task's `.command.*` into
the shard's `logs/`. Sqlite is bookkeeping for `msm cache list` and `gc`, never the hit authority.
It indexes each record and each hit on its own, because this pass is the sole writer of the run's
member events and runs after Nextflow has exited: one unreadable record must cost one record, not
the run's whole bookkeeping behind a single warning. Every on-disk name here is defined once, in
`caching/layout.py` and `caching/invocation.py`.

**CAUTION** On a macOS agent home the cache database must not use WAL. Docker Desktop shares the
folder between the host and the container without working shared memory, and SQLite then reports
`locking protocol` or a malformed database. `Agent.Deploy` writes `DELETE` to
`task_cache/journal_mode` there, and both sides read the mode from that file, because code inside
the container sees a Linux host.

**A pool entry is a data instance, so the store is also the index.** It has a path, a type name,
an identity and the identities it descends from, which is the whole of what a
`DataInstanceLibrary` holds — so `caching/projection.py` reads the entries and hands `Unpack` the
same packed shape `index.yml` uses, and the planner takes the result with no branch added to
`_as_data_lib`. Masking is `AsView`, so scoping by origin, run, tag or type is a set of paths. The
type *name* is what makes this possible and is the one field the compiler had in hand and dropped:
a dtype key is a property-set fingerprint and cannot be read back as a type. A projection is a
live view, not a portable image — its paths are absolute and `MaterializeImage` drops absolute
entries — so staging a store to a remote agent is a separate and larger job.

**An import assigns an identity rather than deriving one.** `mint_import_id` folds a nonce, so
every import act is a separate entry and no two are ever the same. Nothing is stat'd, walked or
read, which is why importing a folder of six hundred thousand files costs what importing one
costs — and is the same reason the type carries the trust, since the declaration *is* what
identifies the data and opening the bytes would answer a question the identity never asked.

This reverses what the pool did first, and the reversal is the point. A derived id answered "what
is this data" with what the caller spelled, and the caller's spelling is not a property of the
data: two physically separate files declared the same way collapsed into one entry, and a
re-declaration of one file could not be said at all. The question the pool can actually observe
is "which act put this here", so that is the question it answers now. Importing one path twice is
two entries, which is how a caller says the second declaration is a second thing, and the newest
claim on a path is the one a reference resolves to.

Two things follow and both are recorded in the manifest, because nothing else holds them once the
id stops carrying the declaration: the `name`, which is what a later reference matches on, and
`imported_at` in nanoseconds, because two imports of one path inside one second are ordinary and
`created_at` cannot order them.

The id deliberately does not fold `CACHE_KEY_VERSION`, and no epoch can reach it: an assigned
identity is not a derivation, so there is nothing an epoch bump could invalidate.
`fabfos/refs.py` stays on the derived path through `pinned_import_id`, whose payload is frozen,
because a DVC pin's md5 genuinely is a content address — there the name *is* the identity, and
`tests/fabfos/test_refs_pin.py` asserts the literals for that reason.

**Collection removes only what it can get back, and only its own.** `gc` refuses a path outside
the cache root and says which rows it refused. It leaves imports alone entirely: `msm data forget`
is the only thing that drops one, and even that removes just the entry and the shard's manifest,
because the pool never held the bytes. The epoch sweep is scoped to derivation keys for the same
reason.

**`trace.jsonl` is the canonical event log, and it records banked work, not run work.** It
rotates on compile and is never truncated. A `SessionStart` sentinel leads every fresh file, and
`cache_hits.jsonl` rotates with it. Rows are appended by `record_run` after Nextflow exits, so a
lone sentinel after a hundred completed tasks means `record_run` has not run yet, not that a
buffer was lost. Each row's `task_hash` is the member key, so a fan-out step has one row per
member. The dataclass in `models/lineage.py` is the row spec.

**A hit and a promotion reach the trace through one emitter.** `record_run` builds both from
the same manifest, so a hit's `produces`, slot ids and dtype keys are the producer's, not the
consumer's. Every field that diverged when the two routes had separate emitters — an empty
output path, a slot id standing in for a file id — was invisible to a warm run and broke a
lineage walk downstream. `tests/audit/test_quadrant_probe.py` dumps the quadrants for
comparison. A step that opts out of caching promotes nothing but still records its members:
skipping it leaves every consumer downstream naming a parent no row accounts for.

**A file's parents are recorded by what produced it.** `ProducedFile.parents` names the files a
member actually read, taken off `PROV` positionally against `FILES` and stored in the shard, so a
hit answers the same way a miss does. `consumes` is the same ids grouped by slot, the form the key
hashes. `CollectResults` is then a merge of those rows — resolve each parent id to another
produced file or to a given, register in topological order — rather than a reconstruction in a
third identity space. A producer that leaves `parents` empty makes its outputs' ancestry
unrecoverable.

**`index.yml` stores the transitively reduced parent graph and `Load` re-expands it.** `Pack`
drops a parent that is also a grandparent; `Unpack` walks the edges back into a closure. So a
caller writes direct parents and reads ancestors, and `Trace` — one hop over the in-memory
`parents` — answers multi-hop questions on any library that has been through a save.

**Nextflow shares one lineage-index object across a multi-product process's outputs.** The
sharing is decided by its output binding, before any code here runs, so the rule is that
nothing may mutate a rendered index in place — corruption needs both a shared object and a
writer, and the writer is the half this repo controls. Deep-copying instead is not the fix: it
changes the rendered index, which feeds `file_instance_id`, which would orphan every existing
cache shard.

**Three version constants, deliberately separate.** `CACHE_KEY_VERSION` is the cache-key epoch;
`LIN_PAYLOAD_VERSION` is the on-wire envelope the Groovy side parses, and v5 of it is where a
member carries `KEY`. They were one constant once, and bumping it for a key-epoch reason desynced
the emitter and failed every containerized step with a masked exit 1 that no fast test could see.
`SHARD_LAYOUT_VERSION` tracks the shard's own layout: the manifest shape and the log capture that
makes a shard's stdout resolve after `rm -rf work/`. The manifest is written in one place and read
by version — a pool holds every shape it was ever written with, and a reader that refuses an old
one turns an upgrade into a cache wipe.

Open weaknesses in this subsystem are tracked in `plans/consolidation-followups.md`.

## Re-exported packages

`models/libraries`, `models/workflow` and `agents` are packages whose `__init__.py` is nothing
but re-exports. They were single files until they grew past readable size; the dotted paths did
not change and are **not allowed to**, because `metasmith/__init__.py` is entirely
commented out, making those paths the public API. None declares `__all__`, since research
notebooks star-import them. `tests/metasmith/unit/test_module_surface.py` holds a snapshot of the
pre-split namespace and fails on any name that stops being reachable.

Two things a re-export does *not* give you, each of which cost a debugging session. **A
re-exported name is importable, not patchable** — `monkeypatch.setattr` on the package rebinds
the package's global while the code still reads the binding in the defining module. And
**`inspect.getsource(pkg)` resolves to the `__init__`**, so a test reading a module's source to
pin a literal must glob the package, and one pinning an *absence* passes trivially otherwise.

In `agents`, `RunWorkflow`/`StageWorkflow`/`CheckWorkflow` each name two things: an `Agent`
method (the client asking) and a free function in `agents.runner` (the agent host doing). Both
are public, so neither is renamed, and `coms/api.py` imports the free functions by bare name —
which makes the `__init__` import order load-bearing. `runner` is imported last and must stay
last.

## The three veneers

`metasmith.ops` is the one implementation; the CLI, the web GUI and the notebook API are veneers
over it. **Nothing shells out to the command line**, and a fix belongs in ops rather than in
whichever surface reported it. There is no server process and no persistent in-memory state —
each call loads what it needs by path and exits, and cold-load cost is small enough that this is
the right trade.

The CLI's surface is `--help` and `docs/metasmith/source/agentic/`. Two things about it are not
discoverable: `--json` routes progress logs to stderr so the stream stays clean, and errors exit
non-zero to stderr rather than being swallowed into a JSON error field. To run against this
checkout's own source rather than whatever an ambient `PYTHONPATH` resolves, use
`./dev/metasmith.sh -r` (and `--gui`) rather than a bare `msm`.

## Web GUI

`msm gui` serves a localhost page covering the same run path as the notebook — ssh host, agent,
data, plan, run, results — without writing Python. Transform *authoring* is deliberately absent.
The Data tab is scoped to an agent because the pool is, and its rail is the agent list itself
rather than a second list to keep in step. Frontend source is `src/metasmith/frontend/` (Svelte 5 + Vite); the bundle it emits is
generated by `./dev/metasmith.sh --build-gui`, **never committed**, and node is a build
dependency deliberately kept out of the conda env. Brand marks are reached through a vite alias
rather than copied, and ship only because vite emits them into the bundle — an icon referenced by
neither `index.html` nor a component would not ship at all.

Test selection is by **directory**, not by hand-written marks: `tests/metasmith/conftest.py` maps
each directory to its markers at collection and fails loudly on a file under no axis. Handing
pytest those paths matters as much as `-m` does — `-m gui` alone still *collects* the whole tree,
and importing the e2e modules costs more than this suite takes to run. The two things that would
quietly undo its few-second runtime are per-test `create_app` (`bind_project` exists precisely so
one app can be re-pointed) and anything that shells out per item.

The invariants below are the ones that fail *silently*; the routes, components and their
behaviour are readable in `src/metasmith/gui/` and `src/metasmith/frontend/`.

- **Every editable object is saved by `PUT /<collection>/<id>` carrying the whole object**,
  identity included, so an id differing from the url is a rename applied as part of the save.
- **Incompleteness is reported, never refused, until launch** — you make an agent days before its
  cluster exists in your ssh config, and a half-filled recipe still solves because that is how you
  find out what a plan needs. So input problems are recorded into the result **at solve time**,
  and the run route refuses on that record rather than on what the page says at click time: the
  verdict must belong to the solve that produced the bundle a run would stage.
- **What a plan was solved from lives in the plan.** The request is rewritten on nearly every
  edit, so it describes the page as it is now and never the bundle beside it — asked whether a
  result is stale, it answers about the editor. The browser fingerprints the recipe it sends and
  the solve stores that string verbatim, minting nothing itself, so one implementation decides
  what a recipe serialises to. That is also why `rows.normalize` runs on *both* sides of the
  wire: a row just built and the same row just read off disk must serialise alike, or the
  fingerprint moves on a reload that changed nothing.
- **`ops.inputs.sync` is the one writer of an input library**, called unconditionally at the top
  of every solve — no gesture to remember, and no state between an edit and a solve that can go
  stale. **The sync is incremental, and that is not tidiness**: identity is a function of path and
  a task key is a function of identity, so a clear-and-rebuild would re-mint every id on every
  solve and cost every user their cache with nothing on screen to say so.
  `tests/metasmith/unit/test_input_rows.py` pins it directly, because a suite that only asserts
  "the library ends up right" passes a rebuild.
- **Which row owns which manifest entry is recorded, not re-derived**, server-side, since the
  browser rewrites the request wholesale on nearly every edit. That record carries the `adopted`
  mark, without which deleting a row could not be expressed — the item outlives the row until the
  next solve, and every read in between would put it back.
- **A value row states no path at all: the library mints a uuid**, once and recorded. A
  user-typed name only ever named a file nothing opens, and renaming it would re-mint identity
  and silently lose the cache.
- **What an array row expands into is keyed on identity, not on sheet position.** A file row
  registers its bound cell as the path; a value row, having none, keys its mint on the union of
  the cells its fields bind. Two sheet rows naming one pangenome are two samples of *one*
  pangenome, and a per-sheet-row key would turn that shared parent into three pangenomes holding
  one genome each — which plans fine, and is wrong.
- **Sharing is a string, not a file** — a versioned prefix so a later format is refused by name
  instead of misread, and a digest so a payload a mail client wrapped is refused instead of
  half-imported. Resolution on arrival is best effort by name, because refusing a whole import
  over one missing name is the worse failure. Lineage in the payload is stated in row **ids,
  never paths**: unbound, every row's path is the same string.
- **`Agent.Pack`'s optional block stringifies every value it writes** — right for the names beside
  it, silently fatal for a mapping, which reloads as a quoted Python literal, stays truthy and
  yields no params. A mapping field is packed on its own. A params *file* has nothing to merge
  into, so it wins whole and says so.
- **The workflow diagram's `<img src>` carries the plan's generation timestamp**, not just the
  theme: the route serves a file cached beside the bundle, so a url that never changes across a
  re-solve is one the browser's cache keeps answering from. The only renderer key is
  `GEOMETRY_VERSION`: a bump rebuilds each stored plan graph and drops its cached drawings on the
  next read, and stamps the template drawing directory. Change how a node is drawn without a bump
  and the old drawings stay on disk.
- **A step's controls sit level with its node, in the drawing's own pixels**, placed at the
  `dag_cy` the server measured off the same geometry `render_svg` is written in terms of. Scaling
  the image, or putting anything between it and the rows box, moves one origin and not the other —
  and since the displacement is about one row tall it reads as rows naming the *next* step.
- **A surface with rows of its own sends them up rather than applying them to what comes back.**
  The recipe's lineage rail posts its own order and each row's measured offset and receives the
  finished drawing, because the engine reorders rows freely when allowed to, and re-baking the
  curves in the browser means a second implementation of the pixel pass with nothing holding the
  two in step.
- **A type name is split in one place and it cuts where the engine cuts** — at the *first* `::`,
  matching `dag_draw.default_label`. The half the page prints is the *name*: a namespace is shared
  by every type in a library, so it never tells two rows apart.
- **A section id is spelled in three places**: `SECTIONS`, the per-section key in `app.selected`,
  and — through `SECTIONS` — what the url hash is validated against. An id added to only the first
  falls back to the first tab on reload, with nothing to say why.
- **The page reaches its API by a relative `api/` path.** Routing is hash-only, so the page is
  always at the root of wherever it is mounted, and a reverse proxy can serve it under a prefix.
  An absolute `/api` works on localhost and breaks only behind such a proxy.
- **A tutorial step names its control by a `data-tour` attribute** in the view that draws it.
  Renaming or removing one breaks nothing visible: the step shows its `waiting` text and never
  completes. A tab keeps its last selection, so a step that asks for something new compares
  against a snapshot, never against "something is selected". The snapshot waits until the
  step's own section is open and `refresh` has marked its list loaded. Taken sooner, as on a
  reload, it is of an empty list, and everything already there counts as new. Rail rows
  (`data-rail-id`) and the `tour` prop on `StageProgress` and `JobLog` are anchors in the same way.
- **A tutorial step's `id` keys the text edits made under `?tourEdit=1`**, so renaming an id
  orphans its edits without warning. The agent, workflow and run a tutorial made are kept per
  tutorial id, each recorded when the step that makes it completes. Both live in that browser's
  local storage only. Nothing on the server ties a workflow to the tutorial that made it.

## DAG rendering

Placement is metasmith's own, in four modules under `models/`: pure geometry, the text/SVG/DOT
backends, colour schemes over a finished layout, and the node/edge API. Graphviz is reached only
for raster formats and only as `neato -n2`, which honours our positions and lays nothing out.

- **A node's id is not its label.** `TransformInstance.name` is the definition file's stem, so a
  plan running one transform three times has three steps named alike; the step number in the id is
  the only thing keeping them apart. Shorten the id and the three fold into one node — after which
  the layout's cycle-breaker cuts edges to restore acyclicity, silently.
- **A repeated block is a shape, never a name.** Products are named per instance, so nothing
  matches as a string; a node's signature is its **fan-in** and the sorted multiset of its
  children's signatures to a bounded depth. Without fan-in, three unrelated merge steps hash alike.
  An instance's block is its descendants minus everything its siblings also reach — *not* its
  dominator subtree, which loses any node with a second parent.
- **Colour is decoration and the layout must never see it.** Every scheme is a pure function of a
  finished `Layout`. Two opposite jobs share the word: `lane` (by column) and `module` are graph
  colouring (touching things differ), while `repeat` is the reverse — every instance of a motif in
  one hue. The scheme keeps the name `lane` because the GUI offers it by that name.
- **`background=False` renders transparent**, for the GUI's card; node fills are untouched, so
  such a drawing is pixel-exact on a card of the theme's colour and only very close on any other.
- **A data label's indent is `NodeGeometry.indent`, never folded into `label_x`.** In the label
  column every node shares one `label_x`, and `DagRail.svelte` takes its gutter from the first
  node's. Fold the indent in and the GUI's gutter shifts whenever the first row is data.

**The layout is two integers per node, and the drawer decides nothing.** `Layout` holds a row
order and a column per node. Runs, bars and routes are derived from those, on half-rows: node row
`r` sits at `2r`, the band above it at `2r − 1`. A node's run holds its column down to the band of
its last child, and every edge into a node meets one bar in that band, so a route has at most one
horizontal leg. A leaf's run ends at `2r + 1`, half-open. End it anywhere later and the next row
cannot reuse the column. The drawer draws every turn as an arc, so an arc is a connection and a
straight line through a junction is a crossing.

**The SVG draws each stretch of line once.** Every child of a node runs down the same column, and
every parent of a node shares its bar, so edges retrace each other. An antialiased stroke drawn
twice darkens its own edge and reads thicker at some zooms. `_strokes` cuts every straight piece
where another touches it, keeps one piece per stretch, and rejoins the pieces into paths with butt
caps. `Geometry` still carries one path per edge, because the GUI highlights edges one at a time.

**The row order is a solve for minimum total edge length over blocks.** `DagRenderer` passes one
block per step: the step and each node whose only producer is that step. A block takes consecutive
rows, head first. Total length is the sum over nodes of in-degree minus out-degree times row, so
the order inside a block is fixed before the search (rearrangement inequality). `_solve_component`
then runs a beam DP over placed sets, one move per block, and `optimal` is true only when no layer
was truncated. Repeated blocks then take one internal order: length outranks congruence.

**CAUTION** Blocks raise the minimum length, by about 7% on a large metagenomics plan over the
unconstrained order. That is the price of keeping outputs under their step, not a solver
regression.

**The columns are solved in stages: fewest columns, then fewest crossings, then least horizontal
travel, with no bends.** A crossing is a live run strictly inside a bar's span other than its
target, including a parent whose run continues below the bar, since the drawing shows it as a
four-way junction. The rule against bends is hard: a node that ends a parent's run takes the column
of one such parent. It never costs width, and can cost a crossing that one more column would win
back, but width outranks crossings. `_columns` is the storyline sweep of Kostitsyna and Nöllenburg
(GD 2015), fixed-parameter in the width, under a beam. `optimal_columns` is true only when no layer
was cut. An unproven result is polished by `_improve`, which moves a run together with every run
stacked straight below it, or the move would open a bend.

Two things were considered and **rejected**:

- **The storyline ILP of Gronemann et al. (GD 2016)**, solved with HiGHS. It still held 285
  crossings on a long plan after 60 s, where the sweep reaches about 40 in under a second.
- **A Sidney decomposition of the row order.** It cannot split a component: in an order-closed
  set, in-degree minus out-degree sums to minus the edges leaving it, never above zero, so the
  whole component is one block.

A 100-node graph takes about 0.8 s, and the 1 s budget is pinned in `tests/metasmith/perf/`. Past
that the result degrades to best-effort rather than failing. Ceilings are pinned in
`tests/metasmith/unit/test_dag_stress.py`, and a solver change may move them either way.

**A blacklist cuts, and `DagMode.STEPS` bypasses.** `DagRenderer(blacklist=...)` deletes every
node whose type `IsA` one of the given types, with its edges, and wires nothing around it.
`DagMode.STEPS` drops every data node and wires each step to the steps its data fed. Pass a generic
type to cut a whole family.

`env` is in `blacklist_namespaces` alongside `lib` and `containers`: an environment is a declared
dependency like any other, so without it every plan DAG grows an `env::*` node per step. Three
defaults have to agree — `BuildDAG`, `RenderDAG`, and `ops.workflow.render_dag`.

**CAUTION** The namespace default catches only the standard library's environments. A library
that declares environments in its own namespace reaches the drawing unless the caller blacklists
its generic environment type.

## Versioning

Two files form the version: `version.txt` (bare PEP 440 release segment, source-controlled,
bumped by hand, no `+` or `-`) and `build_hash.txt` (7-char md5 over the `src/metasmith/` tree,
regenerated at build time, gitignored, absent in fresh checkouts — everything then degrades to
bare semver). `constants.py` derives the full version and container tag from that one chain, and
the wheel name, default agent container and dev-script tag all read it. Identical source ↔
identical hash ↔ identical image tag, which removes the chicken-and-egg of an embedded commit
hash. Pinned by `test_container_tag.py` and `test_dev_sh_tag.py`.

`RELEASE_PROTOCOL.md` is the followable sequence, and its order is load-bearing rather than
stylistic: relays before the image that bakes them, GUI bundle before the wheel whose hash covers
it, and nothing rebuilt between the pip and docker builds.

Note what the GUI bundle does to the hash: it sits inside the tree the hash walks, so **the
version is a function of the git tree *plus* the frontend build**, not of the commit alone. That
is correct — the bundle is part of what ships — and it is reproducible only because
`package-lock.json` pins the toolchain, making vite's output byte-identical across builds,
content-hashed asset names included. Measured, not assumed.

The two Rust products are built separately and shipped differently; see
`docs/bash_relay/architecture.md` and `docs/workflow_solver/architecture.md`.

### When a build artifact may be DVC-pinned

A generated artifact earns a pin when rebuilding it is expensive *and* the pin is genuinely how it
reaches consumers. An artifact that something regenerates on demand does not qualify, and
neither does one nothing reads; the GUI's
`scratch/gui-main` pin managed to be both, snapshotting 31 files of local run detritus that
`dev/metasmith.sh --gui` recreates with `mkdir -p`, and its objects had already left every cache
by the time it was removed.

The consumer-side rule matters more than the pin: **never require the pinned copy to be usable in
place.** A materialised DVC output is a read-only hardlink into a cache shared with every other
worktree, so it cannot be chmodded (that mutates their copy) or unprotected (that dirties the pin
over a permission bit that is not content). Code that needs to *run* a pinned file must copy it
somewhere writable first — `solver_engine._runnable_engine_path` is the worked example, and the
reason it exists is that the alternative failed silently for a long time.

The residual risk is unchanged by any of this and worth stating plainly: a pin whose objects leave
every cache is unrecoverable, because the pin records a hash rather than the bytes. The engine
pin is one careless collection away from being exactly that.

## `src/metasmith/examples/`

The smallest valid metasmith library — agnostic (no host or runtime references) and reusable for
any deploy or runtime smoke test: one namespace, one container pointing at the metasmith image
itself, one transform, and a committed `_metadata/`. It is the one library whose metadata *is*
tracked, precisely so a smoke test needs no build step.
