<script>
  import DeleteControl from '../components/DeleteControl.svelte'
  import LineageBand from '../components/LineageBand.svelte'
  import ParentPicker from '../components/ParentPicker.svelte'
  import TypeSelect from '../components/TypeSelect.svelte'
  import { api } from '../lib/api.svelte.js'
  import { POINTED, link, marks } from '../lib/highlight.js'
  import { ancestorsOf, byKey, candidates, refKey, topoOrder } from '../lib/lineage.js'
  import { entries as rowEntries, hasBlank, perSampleIds } from '../lib/rows.js'

  // Inputs and outputs in one list, and the list *is* the form. They are two
  // headings over one run of rows, the way the ssh rail does managed and native
  // -- the rows stay siblings, and a heading is a label rather than a parent.
  //
  // There used to be a builder card below this one: a form you filled in, then
  // clicked add, then looked at the row that appeared somewhere else. Now the
  // add button makes an empty row here and you fill that in.
  //
  // There is one kind of input row and it never becomes another. A row lives in
  // the request beside the outputs, which have always been request-only; the
  // input library is built from the rows when the workflow is solved. There is
  // therefore nothing to commit, nothing that changes shape under the cursor,
  // and every field on every row is editable for as long as the row exists.
  //
  // An output row is an input row with its path line taken off. That is not a
  // coincidence to be re-derived in two places: both render the same snippet,
  // so the type field and the parents cannot drift apart by a column.
  let {
    rows = [],
    // what the last solve made of them -- a readout, not something this card
    // edits. All it is wanted for is the count an array row stands for.
    items = [],
    targets = [],
    typeOptions = [],
    // the attached sheet: its column names and what the last expansion
    // registered per row
    columns = [],
    rowCount = 0,
    rowUniques = {},
    expansion = null,
    sharedPaths = [],
    // the row references the open case reads, or null when there is one case
    // and it reads every row
    caseRows = null,
    caseShared = [],
    caseName = '',
    oncase,
    // the agents this project has, and what each one's pool holds, for the
    // rows that cite a pool entry rather than name a path
    agentNames = [],
    pools = {},
    onpool,
    // the sheet's own strip, rendered under the inputs band by the view above --
    // it belongs inside this box but it is not this card's business
    tableStrip = null,
    onshared,
    // (type) => {known, produced, consumed, producedVia, consumedVia} -- what
    // the index says about a type, for the line under a row being edited
    counts = null,
    onfocus,
    // reading around a type list, and stopping: what the panel should show
    // while a list is open, and the signal that it is no longer what was asked
    onpreview,
    onpreviewend,
    onremoveRow,
    onremoveTarget,
    onrow,
    ontarget,
    onparents,
    oncommit,
    onadd,
  } = $props()

  // The row questions are imported (see `lib/rows.js`) rather than written
  // here: the server asks the same ones, and a row that reads one way in one
  // place and another in the other is a disagreement nothing on the page can
  // show.
  //
  // Every field keeps two answers: the text typed into it, and the sheet column
  // it reads. With no sheet attached only the text counts. With one, a field
  // reads its column if it names one and its text otherwise -- so a template's
  // constant stays a constant under a sheet. A row reading a column, or a value
  // row descending from one, is one item per sample, the typed text repeated in
  // each; every other row registers once, shared by every sample. Neither answer
  // is rewritten when the other is set, so attaching and detaching a sheet moves
  // between them with nothing to save on a transition. A value entry's *key* is
  // only ever text: it names the field in the object the row writes.
  let hasTable = $derived(columns.length > 0)
  let perSampleRows = $derived(perSampleIds(rows))

  // What the sheet registered is not rows of this recipe. Those items are in the
  // library and in the plan, and two hundred of them here would be two hundred
  // rows with nothing on them to decide -- the array row carries the count.
  let expanded = $derived(items.filter((it) => it.array_id).length)

  // The entries of a value row, and the one place they are written back. A row
  // holds a list of them, so every edit to one is an edit to the whole list --
  // which is what `apply` below hands `sampleField`, in place of the single
  // field name it used to close over.
  const patchEntry = (row, i, patch) => {
    const next = rowEntries(row.row).map((e, k) => (k === i ? { ...e, ...patch } : e))
    onrow?.(row.id, { values: next })
  }
  const addEntry = (row) => {
    onrow?.(row.id, { values: [...rowEntries(row.row), { key: '', value: '', column: '' }] })
    oncommit?.()
  }
  const dropEntry = (row, i) => {
    onrow?.(row.id, { values: rowEntries(row.row).filter((_e, k) => k !== i) })
    oncommit?.()
  }

  // Both halves are the same shape -- `{key, parents: [key]}` over a minted id --
  // so `lib/lineage` answers both from one implementation. An output used to be
  // addressed by its *position*, which is also the thing that changes when the
  // list is re-sorted; it carries an id of its own now, and the positions are
  // put back on the way to disk.
  let inputRows = $derived(
    rows.map((d) => ({
      kind: 'input',
      key: refKey(d.id),
      id: d.id,
      type: d.dtype,
      parents: d.parents ?? [],
      row: d,
    })),
  )

  // An output is named by its *type* and by nothing else. Two outputs of one
  // type used to carry a `#N` here counting the order they are drawn in; what
  // tells them apart now is the highlight that lights the row you are pointing
  // at, which is the one thing an ordinal never did -- you still had to count
  // rows to use it.
  let targetRows = $derived.by(() =>
    topoOrder(
      targets.map((t) => ({ key: refKey(t.id), parents: (t.parents ?? []).map(refKey), t })),
    ).map((r) => ({
      kind: 'target',
      key: r.key,
      id: r.t.id,
      type: r.t.type,
      parents: r.parents,
      set: r.t.set ?? null,
    })),
  )

  let orderedInputRows = $derived(topoOrder(inputRows))

  let inputByKey = $derived(byKey(inputRows))
  let targetByKey = $derived(byKey(targetRows))

  // computed once per half rather than once per open menu: `candidates` would
  // otherwise rebuild the fixpoint for every row on every render
  let inputAncestors = $derived(ancestorsOf(inputRows))
  let targetAncestors = $derived(ancestorsOf(targetRows))

  // Another case's rows look exactly like this case's: two read_pair rows, one
  // per case, and the one edited was whichever came first.
  let caseKeys = $derived.by(() => {
    if (!caseRows) return null
    const keys = new Set([...caseRows, ...caseShared])
    for (const k of [...keys]) for (const up of inputAncestors.get(k) ?? []) keys.add(up)
    return keys
  })
  let showOtherRows = $state(false)
  let otherRowCount = $derived(caseKeys ? inputRows.filter((r) => !caseKeys.has(r.key)).length : 0)
  let shownInputRows = $derived(
    caseKeys && !showOtherRows ? orderedInputRows.filter((r) => caseKeys.has(r.key)) : orderedInputRows,
  )

  // What a row may be given as a parent. The rule itself is shared
  // (`lib/lineage`), because "can this be a parent" has one answer and the two
  // halves having had two is how the outputs came to refuse links that were
  // perfectly legal -- and now the *wording* is shared too, since there is
  // nothing here to word: an option is a row's key and its type, whichever half
  // is asking.
  const optionsFor = (rows, row, anc) =>
    candidates(rows, row.key, anc).map((r) => ({ key: r.key, type: r.type }))

  // Why the menu is empty, when it is. Two honest cases and they are not the
  // same: there is nothing else in this half yet, or everything else in it
  // already descends from this row.
  const parentNote = (rows, options) =>
    options.length
      ? null
      : rows.length < 2
        ? 'nothing else here to descend from yet'
        : 'everything else here already descends from this'

  // A parent whose row has since gone still has to be shown, or an entry would
  // sit in a lineage nothing on the page admits to. The path a parent chip used
  // to lead with is not unique enough to tell rows apart either -- the hover
  // highlight on the row itself already does that -- so the chip states only
  // what the parent *is*, under the same field name an option carries.
  function chosenFor(row, index) {
    return row.parents.map((k) => ({ key: k, type: index.get(k)?.type ?? null }))
  }

  // Which *link* a parent line is. A type name is what a chip and a menu entry
  // both state, and it is shared by every row of that type -- so finding the
  // row by eye is the highlight's job: hovering the line marks the two rows it
  // joins.
  //
  // The link and not just the parent: marking the parent alone left the reader
  // to remember which row they were pointing from, and marking everything
  // downstream of the parent (which is what a node-keyed highlight does to a
  // rail) answered a question nobody asked.
  let hover = $state(null) // {child, parent} | null

  // ... as the roles `DagRail` paints. `link` and nothing around it: this is the
  // one frame with no `related` tier at all, because a parent's *other* children
  // are not what the chip is pointing at. Both bands are handed the one map, and
  // each paints its rail and its rows' backgrounds off it, so the two cannot
  // disagree about what is marked -- which is also why the halves' two id spaces
  // have to stay disjoint.
  let hlMarks = $derived(
    hover ? marks({ role: POINTED, ...link(hover.parent, hover.child) }) : null,
  )

  // A set names its type, then its members. What may be ticked is every library
  // type that is a set type and that some transform makes, asked of the server
  // by type alone -- no solve. The checklist shows them in name order, so a box
  // keeps its place when it is ticked or unticked.
  let setFilter = $state({})
  let setOptions = $state({})
  const optionKey = (target, setType) => `${target}|${setType ?? ''}`
  function askSetOptions(target, setType) {
    const k = optionKey(target, setType)
    if (setOptions[k]) return
    setOptions[k] = { loading: true }
    const q = new URLSearchParams({ target, ...(setType ? { set_type: setType } : {}) })
    api.get(`/project/set-options?${q}`).then(
      (v) => (setOptions[k] = v),
      (e) => (setOptions[k] = { error: e.message }),
    )
  }
  function sharedNamespace(members) {
    const ns = members[0]?.includes('::') ? members[0].split('::')[0] + '::' : ''
    return ns && members.every((m) => m.startsWith(ns)) ? ns : ''
  }
  const typedSet = (row) => (row.set && !Array.isArray(row.set) ? row.set : null)
  const choicesFor = (row) => {
    const s = typedSet(row)
    const more = setOptions[optionKey(row.type, s.type)]?.candidates ?? []
    return [...new Set([...s.members, ...more])]
  }
  $effect(() => {
    for (const row of targetRows) {
      const s = typedSet(row)
      if (s && row.type) askSetOptions(row.type, s.type)
    }
  })

  function setMembers(row, members, on) {
    const s = typedSet(row)
    const keep = new Set(s.members)
    for (const m of members) (on ? keep.add(m) : keep.delete(m))
    ontarget?.(row.id, { set: { type: s.type, members: choicesFor(row).filter((m) => keep.has(m)) } })
    oncommit?.()
  }
  // A plain target gains a set by its type, with nothing ticked yet: the page
  // flags the empty set until a member is picked.
  let pickingSet = $state({})
  function startSet(row) {
    pickingSet[row.id] = true
    askSetOptions(row.type)
  }
  function giveSet(row, setType) {
    pickingSet[row.id] = false
    if (!setType) return
    ontarget?.(row.id, { set: { type: setType, members: [] } })
    oncommit?.()
  }
  function dropSet(row) {
    ontarget?.(row.id, { set: undefined })
    oncommit?.()
  }

  const setType = (row, v) =>
    row.kind === 'target' ? ontarget?.(row.id, { type: v }) : onrow?.(row.id, { dtype: v })

</script>

<!-- The type is always the field, never a word standing in for it -- an input
     and an output name a type through the same combobox the same way. Focusing
     it is what moves the panel onto that type, in place of the click that used
     to open it.

     The focus-out is what saves it. A combobox is a box plus a caret button, so
     "left the field" is focus leaving the whole control rather than the input
     inside it -- tabbing from the box to the caret is not leaving. Without this
     a type typed and tabbed away from persisted nothing until some other field
     happened to blur.

     Focusing the row and picking a type are two moves and both aim the panel:
     the first says "this row", and no second `focusin` fires after a pick, so
     without the second the panel would still be showing whatever the row held
     before. A field blurred mid-type without a pick deliberately moves nothing
     -- the persist below is all that happens -- so the panel never chases half
     a name. -->
{#snippet typeCell(row)}
  <div
    class="typefield"
    onfocusin={() => onfocus?.(row.type)}
    onfocusout={(e) => {
      if (!e.currentTarget.contains(e.relatedTarget)) oncommit?.()
    }}
  >
    <TypeSelect
      value={row.type ?? ''}
      options={typeOptions}
      placeholder="namespace::type"
      onchange={(v) => setType(row, v)}
      oncommit={(picked) => {
        // `onfocus` aims the panel, `oncommit` writes the recipe to disk --
        // two props one line apart, and only the name of the parameter says
        // which value belongs to which
        onfocus?.(picked)
        oncommit?.()
      }}
      onpreview={(t) => onpreview?.(t)}
      onclose={() => onpreviewend?.()}
    />
  </div>
{/snippet}

<!-- What a row *is* and what it came from. This is the whole of an output row
     and the second line of an input one -- one snippet, so the two cannot drift
     apart by a column. The trailing cell is fixed width whether or not it holds
     anything, which is what keeps the delete on an input's first line over the
     delete on an output. -->
{#snippet detail(row)}
  {@const isTarget = row.kind === 'target'}
  {@const peers = isTarget ? targetRows : inputRows}
  {@const options = optionsFor(peers, row, isTarget ? targetAncestors : inputAncestors)}
  <div class="row-item detail">
    <div class="typecell">{@render typeCell(row)}</div>
    <div class="parentcell">
      <ParentPicker
        self={row.key}
        chosen={chosenFor(row, isTarget ? targetByKey : inputByKey)}
        {options}
        note={parentNote(peers, options)}
        onadd={(k) => onparents?.(row, [...row.parents, k])}
        onremove={(k) => onparents?.(row, row.parents.filter((x) => x !== k))}
        onhover={(link) => (hover = link)}
      />
    </div>
    <span class="trail">
      {#if isTarget}
        <DeleteControl title="stop wanting this" onconfirm={() => onremoveTarget?.(row.id)} />
      {/if}
    </span>
  </div>
{/snippet}

<!-- One field, two stores. Under a sheet the select picks which one the field
     reads: a column, or the text typed beside it. A column carries the finished
     value -- metasmith never builds a string out of one -- so the text box goes
     away while one is picked. Without a sheet there is only the text.

     Neither write touches the other store, so picking "a value" again brings
     back the text, and detaching the sheet brings back the text too. A binding
     naming a column *this* sheet lacks is offered as itself and left alone, so
     re-attaching the sheet it came from restores it.

     `field` is only a name, for the label an assistive reader gets. What a
     write means is the caller's business: a path sets one key on the row, a
     value entry rewrites the whole list it is a member of. -->
{#snippet sampleField(row, field, value, column, placeholder, mono, apply, bind)}
  {#if hasTable}
    <select
      class="colpick{mono ? ' mono' : ''}"
      class:grow={!!column}
      class:unset={!column && !String(value ?? '').trim()}
      aria-label={`${field}: a column of the attached sheet, or a value`}
      value={column}
      onchange={(e) => {
        bind(e.currentTarget.value)
        // a select has no blur-after-typing to save on, so the change *is* the
        // commit -- without this every choice would sit unpersisted until some
        // other field happened to blur
        oncommit?.()
      }}
    >
      <option value="">a value, the same for every sample</option>
      {#each columns as c}<option value={c}>column: {c}</option>{/each}
      {#if column && !columns.includes(column)}
        <option value={column}>column: {column} (not in this sheet)</option>
      {/if}
    </select>
  {/if}
  {#if !hasTable || !column}
    <input
      class="grow{mono ? ' mono' : ''}"
      {value}
      {placeholder}
      spellcheck="false"
      oninput={(e) => apply(e.currentTarget.value)}
      onblur={() => oncommit?.()}
    />
  {/if}
{/snippet}

<!-- One field of a value row: its key, and what it holds. The key is literal in
     both states and never a column -- so the grouping key, what fans out and
     the validation messages all read one set of fields, and a key that happens
     to match a column name means nothing. With one entry the key is optional
     and says so; with two or more it is what the field is called in the object
     the row writes, and the server refuses a launch off a recipe where one is
     blank. -->
{#snippet valueEntry(row, ents, i)}
  {@const e = ents[i]}
  {@const only = ents.length === 1}
  <input
    class="keybox"
    value={e.key}
    placeholder={only ? 'key (optional)' : 'key'}
    aria-label="the key this field is written under"
    spellcheck="false"
    oninput={(ev) => patchEntry(row, i, { key: ev.currentTarget.value })}
    onblur={() => oncommit?.()}
  />
  {@render sampleField(
    row,
    `values.${i}`,
    e.value,
    e.column,
    'GCF_000005845.2',
    false,
    (text) => patchEntry(row, i, { value: text }),
    (col) => patchEntry(row, i, { column: col }),
  )}
{/snippet}

<!-- What an input row holds -- a path or a literal value -- is a switch on the
     row, not a choice made once when it was added. Two labelled halves, one of
     them lit: a slider reads as one thing to flip, and a flip is exactly what
     changing which fields the row shows underneath it is. -->
{#snippet modeSwitch(row)}
  <div class="modeswitch" role="group" aria-label="where this row's data comes from">
    <button
      type="button"
      class:on={row.row.mode !== 'value' && row.row.mode !== 'pool'}
      title="a path on disk"
      onclick={() => onrow?.(row.id, { mode: 'file' })}
    >file</button>
    <button
      type="button"
      class:on={row.row.mode === 'value'}
      title="a literal value"
      onclick={() => onrow?.(row.id, { mode: 'value' })}
    >value</button>
    <button
      type="button"
      class:on={row.row.mode === 'pool'}
      title="something already imported into a worker's pool"
      onclick={() => {
        const agent = row.row.agent || agentNames[0] || ''
        onrow?.(row.id, { mode: 'pool', agent })
        onpool?.(agent)
      }}
    >pool</button>
  </div>
{/snippet}

<!-- A pool row names an entry rather than a path, and that is the whole
     difference: the identity was assigned when the data was imported, so it
     does not move between one solve and the next and this machine never has to
     be able to see the file. The type is not asked for -- the import is what
     said what the data is. -->
{#snippet poolPicker(row)}
  {@const agent = row.row.agent || ''}
  {@const entries = pools[agent] ?? []}
  {@const match = entries.find((e) => e.name === row.row.ref || e.instance_id === row.row.ref)}
  <select
    class="poolagent"
    value={agent}
    title="whose pool — a pool lives at one worker's home"
    onchange={(e) => {
      onrow?.(row.id, { agent: e.currentTarget.value, ref: '' })
      onpool?.(e.currentTarget.value)
    }}
  >
    {#if !agentNames.length}
      <option value="">no workers yet</option>
    {/if}
    {#each agentNames as a}
      <option value={a}>{a}</option>
    {/each}
  </select>
  <input
    class="grow mono"
    list={`msm-pool-${row.id}`}
    placeholder="the name it was imported under"
    value={row.row.ref ?? ''}
    oninput={(e) => onrow?.(row.id, { ref: e.currentTarget.value })}
    onblur={() => oncommit?.(row.id)}
  />
  <datalist id={`msm-pool-${row.id}`}>
    {#each entries as e}
      <option value={e.name || e.instance_id}>{e.dtype}</option>
    {/each}
  </datalist>
  {#if match}
    <span class="tag mono" title={match.path}>{match.dtype}</span>
  {/if}
{/snippet}

<div class="col" style="gap:10px">
  <h3>recipe</h3>

  <div class="rows">
    {#if tableStrip}
      <div class="heading samples small muted spread">
        <span>samples</span>
        <span class="count">
          {columns.length ? `${rowCount} row(s) · ${columns.length} column(s)` : 'none attached'}
        </span>
      </div>
      {@render tableStrip()}
    {/if}

    <div class="heading in small muted spread">
      <span>inputs</span>
      <span class="count">
        {rows.length} row(s){expanded ? ` · ${expanded} from the sheet` : ''}
      </span>
    </div>
    {#if inputRows.length === 0}
      <p class="small muted pad">
        Nothing here yet. Add the files and values you have — the planner works
        out the steps from their types alone.
      </p>
    {:else}
      <LineageBand rows={shownInputRows} marks={hlMarks}>
        {#snippet body(row)}
          {@const info = row.type && counts ? counts(row.type) : null}
          {@const blank = hasBlank(row.row)}
          {@const perSample = perSampleRows.has(row.id)}
          <!-- Two lines, not one: the path is the longest thing on an input row and
               was being squeezed into a sliver beside a combobox and a menu. What
               the row points at goes on the first line; what it *is* and what it
               came from go on the second -- and that second line is the whole of an
               output row. -->
          {#if row.row.mode === 'value'}
            {@const ents = rowEntries(row.row)}
            <!-- A value row holds a list, one line per entry. One entry is
                 what a value row has always been -- a box, with an optional
                 key beside it -- and it stays on the switch's own line so
                 the common row does not grow. Give it a key, or a second
                 entry, and the row writes the JSON object those pairs
                 describe instead of the text: which is the point, since
                 hand-typed JSON in that box has braces in it and braces are
                 what make a row a sample array.

                 The add sits hard left, against the switch, on the switch's
                 own line: a second entry pushes the fields down under it
                 rather than moving the button that made them, and it is
                 nowhere near the deletes on the right. -->
            <div class="row-item">
              {@render modeSwitch(row)}
              <button class="star" title="another field, under its own key" onclick={() => addEntry(row)}>+</button>
              {#if ents.length === 1}
                {@render valueEntry(row, ents, 0)}
              {:else}
                <span class="grow"></span>
              {/if}
              <span class="trail">
                <DeleteControl title="discard this row" onconfirm={() => onremoveRow?.(row.id)} />
              </span>
            </div>
            {#if ents.length > 1}
              {#each ents as _e, i}
                <div class="row-item entryline">
                  {@render valueEntry(row, ents, i)}
                  <span class="trail fieldtrail">
                    <DeleteControl title="discard this field" onconfirm={() => dropEntry(row, i)} />
                  </span>
                </div>
              {/each}
            {/if}
          {:else if row.row.mode === 'pool'}
            <div class="row-item">
              {@render modeSwitch(row)}
              {@render poolPicker(row)}
              <span class="trail">
                <DeleteControl title="discard this row" onconfirm={() => onremoveRow?.(row.id)} />
              </span>
            </div>
          {:else}
            <div class="row-item">
              {@render modeSwitch(row)}
              {@render sampleField(
                row,
                'path',
                row.row.path,
                row.row.column,
                '/data/sample_01.fastq.gz or https://…',
                true,
                (text) => onrow?.(row.id, { path: text }),
                (col) => onrow?.(row.id, { column: col }),
              )}
              <span class="trail">
                <DeleteControl title="discard this row" onconfirm={() => onremoveRow?.(row.id)} />
              </span>
            </div>
          {/if}

          {@render detail(row)}

          {#if caseRows}
            <div class="notes row wrap small">
              <button
                class="star"
                class:on={caseRows.includes(row.key)}
                aria-pressed={caseRows.includes(row.key)}
                title={caseRows.includes(row.key)
                  ? `case ${caseName} reads this row`
                  : `funnel this row into case ${caseName}`}
                onclick={() => oncase?.(row.key, !caseRows.includes(row.key))}
              >{caseRows.includes(row.key) ? `in ${caseName}` : `add to ${caseName}`}</button>
            </div>
          {/if}

          {#if hasTable}
            <!-- With a sheet attached this row is one declaration, not N rows:
                 what it says about itself is a count of how many items it
                 stands for. A blank field makes that count zero, and saying so
                 here is what keeps the row from going quiet. A row the sheet
                 does not expand is one item, and the solve hands it to every sample. -->
            <div class="notes row wrap small">
              {#if blank}
                <span class="tag warn">pick a column or give a value for every field — this registers nothing</span>
              {:else if !perSample}
                <span class="tag" title="the sheet does not expand this row, so it is one item every sample sees">× 1, shared</span>
              {:else if expansion?.counts?.[row.id]}
                <span class="tag">× {expansion.counts[row.id]} registered</span>
              {:else}
                <span class="tag">× {rowUniques[row.id] ?? rowCount} once expanded</span>
              {/if}
              <!-- A sample's mask is one index item's lineage, so a per-sample
                   row's items are in no sample but their own. Marking one shared
                   puts it in every sample: the usual shape is a column repeating
                   one path down every row, which groups onto the single instance
                   this then shares.

                   Keyed by the row, not by a path: a row may not have one yet,
                   and the generate turns the reference into every path that row
                   registered, between the sync that made them and the solve
                   that reads them. -->
              {#if perSample}
                <button
                  class="star"
                  class:on={sharedPaths.includes(row.key)}
                  aria-pressed={sharedPaths.includes(row.key)}
                  title={sharedPaths.includes(row.key)
                    ? 'every sample sees this'
                    : 'let every sample see this — a reference beside the per-sample files is otherwise in no sample at all'}
                  onclick={() => onshared?.(row.key, !sharedPaths.includes(row.key))}
                >shared by every sample</button>
              {/if}
            </div>
          {/if}

          {#if row.type && !info?.known}
            <div class="notes row wrap small">
              <span class="tag warn">not a type in this library</span>
            </div>
          {/if}
        {/snippet}
      </LineageBand>
    {/if}

    <div class="addrow">
      <!-- One button, not a choice up front: a path and a value are the same
           kind of thing to add, a row, and what it holds is a switch on the row
           itself rather than a different action to take here. -->
      <button class="small" onclick={() => onadd?.('input')}>+ an input</button>
      {#if otherRowCount}
        <button class="small" onclick={() => (showOtherRows = !showOtherRows)}>
          {showOtherRows ? `hide the rows ${caseName} does not read` : `${otherRowCount} row(s) only other cases read`}
        </button>
      {/if}
    </div>

    <div class="heading out small muted spread">
      <span>outputs</span>
      <span class="count">{targets.length} wanted</span>
    </div>
    {#if targetRows.length === 0}
      <p class="small muted pad">Nothing wanted yet. Add at least one to solve.</p>
    {:else}
      <!-- a wanted output is a requested one: the engine's solid marker, the
           same one the plan's diagram draws it with -->
      <LineageBand rows={targetRows} kind="target" marks={hlMarks}>
        {#snippet body(row)}
          {@const info = row.type && counts ? counts(row.type) : null}
          {@const dup = targetRows.some(
            (o) =>
              o.id !== row.id &&
              o.type === row.type &&
              row.type &&
              JSON.stringify([...o.parents].sort()) === JSON.stringify([...row.parents].sort()) &&
              JSON.stringify(o.set) === JSON.stringify(row.set),
          )}
          {@render detail(row)}

          {#if Array.isArray(row.set)}
            <div class="notes row wrap small">
              <span class="tag warn">its set is a bare list; a set names its type</span>
              <button class="small" onclick={() => dropSet(row)}>drop the set</button>
            </div>
          {:else if row.set}
            {@const all = choicesFor(row).sort()}
            {@const asked = setOptions[optionKey(row.type, row.set.type)]}
            {@const q = (setFilter[row.id] ?? '').trim().toLowerCase()}
            {@const shown = q ? all.filter((m) => m.toLowerCase().includes(q)) : all}
            {@const ns = sharedNamespace(all)}
            <details class="setedit notes small">
              <summary class="muted">
                a set of <span class="mono">{row.set.type}</span>: {row.set.members.length} of {all.length}
                {#if row.set.members.length === 0}<span class="tag warn">pick at least one</span>{/if}
              </summary>
              <div class="setbox">
                <div class="setbar">
                  {#if all.length > 12}
                    <input
                      class="setfilter"
                      placeholder="filter"
                      aria-label="filter members"
                      value={setFilter[row.id] ?? ''}
                      oninput={(e) => (setFilter[row.id] = e.currentTarget.value)}
                    />
                  {/if}
                  <button class="small" onclick={() => setMembers(row, shown, true)}>all{q ? ' shown' : ''}</button>
                  <button class="small" onclick={() => setMembers(row, shown, false)}>none{q ? ' shown' : ''}</button>
                  {#if asked?.loading}<span class="muted">finding candidates…</span>{/if}
                  {#if asked?.error}<span class="tag warn">{asked.error}</span>{/if}
                  <button class="small danger drop" onclick={() => dropSet(row)}>drop the set</button>
                </div>
                <div class="setlist">
                  {#each shown as m (m)}
                    {@const on = row.set.members.includes(m)}
                    <label class="mono" class:off={!on} title={m}>
                      <input type="checkbox" checked={on} onchange={(e) => setMembers(row, [m], e.currentTarget.checked)} />
                      <span class="truncate">{m.slice(ns.length)}</span>
                    </label>
                  {:else}
                    <span class="muted">no member matches</span>
                  {/each}
                </div>
              </div>
            </details>
          {:else if row.type && info?.known}
            {@const asked = setOptions[optionKey(row.type)]}
            {#if pickingSet[row.id]}
              <div class="notes row wrap small setbar">
                {#if asked?.loading}
                  <span class="muted">finding set types…</span>
                {:else if asked?.error}
                  <span class="tag warn">{asked.error}</span>
                {:else if !asked?.set_types?.length}
                  <span class="muted">nothing that makes this takes a set</span>
                  <button class="small" onclick={() => giveSet(row, null)}>close</button>
                {:else}
                  <label class="row">
                    a set of
                    <select onchange={(e) => giveSet(row, e.currentTarget.value)}>
                      <option value="">pick a set type</option>
                      {#each asked.set_types as t (t)}<option value={t}>{t}</option>{/each}
                    </select>
                  </label>
                  <button class="small" onclick={() => giveSet(row, null)}>cancel</button>
                {/if}
              </div>
            {:else}
              <div class="notes row wrap small">
                <button class="small" onclick={() => startSet(row)}>+ a member set</button>
              </div>
            {/if}
          {/if}
          {#if row.type || dup}
            <div class="notes row wrap small">
              {#if row.type && !info?.known}
                <span class="tag warn">not a type in this library</span>
              {:else if info?.known && info.produced === 0}
                <span class="muted">nothing can make this — the plan will not solve</span>
              {/if}
              {#if dup}
                <span class="tag warn">already wanted, with the same lineage</span>
              {/if}
            </div>
          {/if}
        {/snippet}
      </LineageBand>
    {/if}

    <div class="addrow">
      <button class="small" onclick={() => onadd?.('output')}>+ an output</button>
    </div>
  </div>
</div>

<style>
  .rows {
    border: 1px solid var(--line);
    border-radius: var(--radius);
    /* not hidden: a parent menu and a type list both hang out of their row */
    overflow: visible;
  }
  /* The two halves stay siblings in the one box, so the band is the only thing
     telling them apart -- it has to be loud enough to read as a division rather
     than as another row. An accent edge and the half's own count do that; a
     wrapper element around each half would do it too, and would also change
     what `:last-child` and `:first-child` mean two rules down. */
  .heading {
    padding: 6px 10px;
    background: var(--panel-2);
    border-bottom: 1px solid var(--line);
    box-shadow: inset 3px 0 0 var(--accent);
    text-transform: uppercase;
    letter-spacing: 0.06em;
    font-size: 11px;
  }
  /* a band midway down the box is a seam, not a label at its top -- which one
     that is shifts now that samples can lead, so it is structural rather than
     pinned to `.out` */
  .heading:not(:first-child) { border-top: 3px solid var(--line); }
  .heading .count { text-transform: none; letter-spacing: 0; }
  /* A row and everything about how it sits beside a rail is `LineageBand`'s,
     including the border under it -- Svelte scopes styles per component, so a
     rule here could not reach those rows anyway. What is left in this box is
     the two add-rows, which are this card's own elements and carry the same
     border so the run of rows reads as one list. The last of them closes the
     box, so it drops it. */
  .addrow { border-bottom: 1px solid var(--line); }
  .rows > .addrow:last-child { border-bottom: none; }
  .row-item {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 6px 10px;
  }
  /* file and value are the same row seen two ways, so the row may not change
     height between them. A path is drawn in the mono face at 12.5px and a value
     in the proportional one at the page size, and a field left to size itself
     off its own font is a pixel or two taller in one mode than the other --
     which twitches the row, which redraws the lineage rail measured against it.
     Pinned here rather than globally: nothing else on the page swaps a field's
     face under the cursor. */
  .row-item input,
  .row-item select {
    height: 28px;
  }
  /* an input's own text sits inside a line box and wants the nudge; a select's
     does not -- its value is centered by the UA's own layout, and giving it
     the same line-height only pushes that centering past the fixed height
     above, clipping the bottom of the text. */
  .row-item input { line-height: 1.35; }
  /* the second line of an input row, and the whole of an output row: same
     columns, no gap above it, so an input's two lines read as one row */
  .row-item.detail { align-items: flex-start; padding-top: 0; }
  /* ...except on an output, where it is the first line rather than the second */
  .row-item.detail:first-child { padding-top: 6px; }
  .notes {
    gap: 6px;
    align-items: baseline;
    padding: 0 10px 6px 10px;
  }
  .notes:empty { display: none; }
  .setedit summary { cursor: pointer; }
  .setbox {
    margin-top: 4px;
    border: 1px solid var(--line);
    border-radius: var(--radius);
    background: var(--sunken);
  }
  .setbar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px;
    padding: 6px 8px;
    background: var(--panel-2);
    border-bottom: 1px solid var(--line);
    border-radius: var(--radius) var(--radius) 0 0;
  }
  .setbar button { padding: 2px 10px; }
  .setfilter { height: 26px; flex: 0 1 16em; min-width: 8em; padding: 2px 8px; }
  .setbar .drop { margin-left: auto; }
  .setlist {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(18em, 1fr));
    gap: 0 8px;
    max-height: 17em;
    overflow-y: auto;
    padding: 4px;
  }
  .setlist label {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr);
    align-items: center;
    gap: 8px;
    padding: 2px 6px;
    border-radius: var(--radius);
    cursor: pointer;
  }
  .setlist label:hover { background: var(--panel-2); }
  .setlist label.off { color: var(--muted); }
  .setlist input { width: auto; margin: 0; accent-color: var(--accent); }
  .setlist > .muted { padding: 2px 6px; }
  .addrow {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    padding: 6px 10px;
  }
  .pad { padding: 8px 10px; margin: 0; }
  /* the type field is a combobox, not a word. It used to fight the path for the
     width of one line; now it owns the detail line's first column instead. */
  .typecell { flex: 1 1 240px; min-width: 140px; max-width: 360px; }
  .typefield { min-width: 0; }
  .parentcell { flex: 1 1 auto; min-width: 0; padding-top: 1px; }
  /* 20px whether or not it holds a delete: it is what puts an output's × over
     the × on an input's first line -- so nothing else may live in it. A value
     row's add button sits on the left, against the mode switch. */
  .trail {
    flex: 0 0 auto;
    min-width: 20px;
    display: flex;
    gap: 4px;
    justify-content: flex-end;
    align-items: center;
  }
  /* one field of a multi-field value row: indented under the line carrying the
     mode switch, so the block reads as belonging to the row rather than as
     three rows that happen to be adjacent */
  .row-item.entryline { padding-top: 0; padding-left: 28px; }
  /* a field's × is inset from the row's ×, which stays hard right: two deletes
     in one column would read as the same delete, and one of them discards the
     whole row */
  .trail.fieldtrail { padding-right: 16px; }
  /* narrow, like `.cols`: a key is one word and the value beside it is what
     wants the width */
  .keybox { flex: 0 1 8em; min-width: 4em; }
  /* beside the text box it is the narrow one; alone, it takes the width */
  .colpick { flex: 0 1 14em; min-width: 8em; }
  .colpick.grow { flex: 1; }
  /* a field under a sheet with neither a column nor a value. It is a blank in
     the recipe, and the row's own note says so -- this is only what makes the
     blank findable in a long list. */
  .unset { border-color: var(--warn, var(--line)); }

  /* two labelled halves, one lit -- a slider read as one control to flip
     rather than two buttons doing different things */
  .modeswitch {
    flex: 0 0 auto;
    display: inline-flex;
    border: 1px solid var(--line);
    border-radius: 999px;
    overflow: hidden;
  }
  .modeswitch button {
    border: none;
    background: none;
    color: var(--muted);
    padding: 2px 9px;
    font-size: 11px;
  }
  .modeswitch button.on { background: var(--accent); color: var(--panel); }
  .poolagent { max-width: 12ch; }
</style>
