// What the tours share. A step's `done(ctx, app)` is polled every frame while
// the step is open, so these read what is on screen right now and nothing slower.

export const $ = (sel) => document.querySelector(sel)

export const entry = (type) => () => $(`.entry[data-row-type="${type}"]`)
export const railRow = (id) => () => (id ? $(`[data-rail-id="${CSS.escape(id)}"]`) : null)

// A remembered selection is not an action: the tabs keep what was last open,
// so steps that ask for something new compare against what was there when
// the step opened.
export const names = (list, key = (x) => x.name) => new Set(list.map(key))
export const runId = (r) => `${r.workflow}/${r.name}`

// Where a step happens, given what this pass has made so far: the recovery a
// "take me there" and a jump from the Tutorials tab both use.
export const atWorkflow = (l) => ({ section: 'workflows', id: l.workflow })
export const atRun = (l) => ({ section: 'runs', id: l.run })
