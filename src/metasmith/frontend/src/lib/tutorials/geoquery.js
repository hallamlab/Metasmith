// The GUI twin of docs/metasmith/source/tutorials/geoquery.rst: the same
// template on the same two AOIs, reached by clicking instead of typing.
// A step's `id` is what an edit made with `?tourEdit=1` is keyed by, so it
// outlives a reordering.

import { app } from '../state.svelte.js'
import { $, entry, railRow, names, runId, atWorkflow, atRun } from './helpers.js'

const TEMPLATE = 'geoquery_from_aoi_table'
// msm gui copies the package's example resources into the project folder, and
// a file row takes an absolute path
const AOIS = 'example_resources/tutorials/geoquery_aois.kml'

const aoiPath = () => entry('geoquery::aoi_table')()?.querySelector('input.grow')?.value.trim() ?? ''

export default {
  id: 'geoquery',
  title: 'Geospatial features for your areas of interest',
  summary: 'Two areas of interest, queried against 73 open-data sources, from a KML file to a dataset of tables.',
  duration: 'about 20 minutes, most of it waiting',
  makes: ['workflow', 'run'],
  steps: [
    {
      id: 'intro',
      chapter: 'start',
      title: 'Geospatial query',
      body: [
        'This runs the geoquery template on a KML file of two areas of interest (AOIs): an open-pit mine in British Columbia and a quarter section of farmland in Saskatchewan. 73 public open-data sources are asked about each one, and the answers come back as a dataset of tables.',
        'It follows the Python geoquery tutorial step for step, and assumes you finished the pangenome tutorial: you have a deployed local worker and know the recipe, solve and run pages.',
      ],
    },

    {
      id: 'worker',
      chapter: 'worker',
      title: 'Have a worker ready',
      target: '[data-tour="tab-agents"]',
      placement: 'bottom',
      body: [
        'A worker runs the steps. The one from the pangenome tutorial works here: every geoquery step runs in its own container, so the worker needs Docker or Apptainer and nothing else.',
        'They are listed under `Workers`. No deployed worker yet? Make and deploy one there, as in the pangenome tutorial.',
      ],
      do: 'check that a deployed worker is listed under `Workers`',
      doneText: 'a worker is ready',
      done: (_c, app) => app.agents.some((a) => a.deployed),
    },

    {
      id: 'open-workflows',
      chapter: 'workflow',
      title: 'Open the workflows',
      target: '[data-tour="tab-workflows"]',
      placement: 'bottom',
      body: ['A template packages a whole recipe: the inputs it takes, the outputs it makes and the contracts between them. You give it only your file.'],
      do: 'click `Workflows`',
      done: (_c, app) => app.section === 'workflows',
    },
    {
      id: 'new-workflow',
      chapter: 'workflow',
      title: 'Start a new one',
      target: '[data-tour="new-workflow"]',
      placement: 'right',
      where: () => ({ section: 'workflows' }),
      body: ['A new workflow starts from a template.'],
      do: 'click `+ workflow`',
      done: () => !!$('[data-tour="template-select"]'),
    },
    {
      id: 'template',
      chapter: 'workflow',
      title: 'Choose the geoquery template',
      target: '[data-tour="template-select"]',
      placement: 'bottom',
      where: () => ({ section: 'workflows' }),
      body: ['The name says what it makes and what it starts from: geospatial features from a table of AOIs.'],
      do: `choose \`${TEMPLATE}\``,
      done: () => $('[data-tour="template-select"]')?.value === TEMPLATE,
      waiting: 'Click `+ workflow` to open the template chooser again.',
    },
    {
      id: 'create',
      chapter: 'workflow',
      title: 'Create it',
      target: '[data-tour="template-create"]',
      placement: 'top',
      where: () => ({ section: 'workflows' }),
      body: ['The preview is the whole plan, one lane per source, so it is wide. The next steps narrow it to read one lane.'],
      do: 'click `create`',
      enter: (c, app) => (c.workflowsBefore = names(app.workflows)),
      done: (c, app) =>
        app.section === 'workflows' &&
        !!app.selected.workflows &&
        !!c.workflowsBefore &&
        !c.workflowsBefore.has(app.selected.workflows) &&
        !$('[data-tour="template-select"]'),
      link: (_c, app) => ({ workflow: app.selected.workflows }),
      waiting: 'Click `+ workflow` and choose the template again.',
    },
    {
      id: 'recipe',
      chapter: 'workflow',
      title: 'Read the recipe',
      target: '#msm-recipe',
      where: atWorkflow,
      body: [
        'One input: a `geoquery::aoi_table`, a KML or GeoJSON file of named polygons. Six outputs: the normalised AOIs, the long and wide observation tables, the coverage matrix, the gaps and the published dataset.',
        'Two outputs carry a member set. Each source is its own contract, and the set names which sources to ask.',
      ],
      waiting: 'Open the workflow you just created from the list on the left.',
    },
    {
      id: 'aoi-file',
      chapter: 'workflow',
      title: 'Give it the AOI table',
      target: entry('geoquery::aoi_table'),
      placement: 'right',
      where: atWorkflow,
      body: [
        'The AOI table is a file, so the row stays on `file`, and a file row takes an absolute path. metasmith copied this one into the project folder when the GUI first started.',
        'Any KML or GeoJSON of named polygons works the same way. The dataset is titled after the file.',
      ],
      get snippet() {
        return { text: `${app.project?.root ?? '<project folder>'}/${AOIS}`, label: 'copy the path' }
      },
      do: 'copy the path and paste it into the row',
      done: () => {
        const p = aoiPath()
        return p.startsWith('/') && p.endsWith('.kml')
      },
      waiting: 'Open the workflow you just created from the list on the left.',
    },
    {
      id: 'source-set',
      chapter: 'workflow',
      title: 'Open a member set',
      target: entry('geoquery::observations_long'),
      placement: 'left',
      where: atWorkflow,
      body: [
        'This output takes every source in its set: 73 of 73. Untick a source in both sets to skip it; the dataset output has the same list.',
        'Leave all 73 ticked to follow the Python tutorial, which runs every source.',
      ],
      do: 'open `a set of geoquery::source_table` and look through the sources',
      doneText: 'opened',
      done: () => !!entry('geoquery::observations_long')()?.querySelector('details.setedit[open]'),
      dim: false,
    },
    {
      id: 'solve',
      chapter: 'plan',
      title: 'Solve',
      target: '[data-tour="solve"]',
      placement: 'right',
      where: atWorkflow,
      wait: true,
      watch: [{ target: '[data-tour="solve-progress"]', label: 'solving' }],
      body: ['The planner works back from the six outputs to your AOI table and picks a contract for every step between.'],
      do: 'click `solve`',
      doneText: 'solved',
      done: () => !!$('[data-tour="plan-ok"]'),
    },
    {
      id: 'plan',
      chapter: 'plan',
      title: 'Read the plan',
      target: '[data-tour="plan"]',
      where: atWorkflow,
      body: [
        '76 steps: one normalises the AOIs, 73 fetch one source each, one aggregates the source tables, and one publishes the dataset. Every fetch lane has the same shape: the normalised AOIs in, one source table out.',
      ],
      do: 'click a fetch step to read about it on the right',
      doneText: 'explored',
      touch: '[data-tour="plan"] .dag-scroll button',
      touchOn: ['pointerdown'],
      dim: false,
    },

    {
      id: 'run-agent',
      chapter: 'run',
      title: 'Choose where it runs',
      target: '[data-tour="run-agent"]',
      placement: 'right',
      where: atWorkflow,
      body: ['Pick your deployed worker. Workers that are not ready are greyed out, with the reason beside them.'],
      do: 'choose your deployed worker',
      done: (_c, app) => {
        const v = $('[data-tour="run-agent"]')?.value
        return !!v && app.agents.some((a) => a.name === v && a.deployed)
      },
      link: () => ({ agent: $('[data-tour="run-agent"]')?.value }),
      waiting: 'Solve the workflow first: running unlocks once there is a plan.',
    },
    {
      id: 'launch',
      chapter: 'run',
      title: 'Stage and run',
      target: '[data-tour="launch"]',
      placement: 'right',
      where: atWorkflow,
      body: ['Staging copies the plan and the AOI table into the worker\'s home. Then Nextflow runs the steps.'],
      do: 'click `stage and run`',
      enter: (c, app) => (c.runsBefore = names(app.runs, runId)),
      done: (c, app) =>
        app.section === 'runs' && !!app.selected.runs && !!c.runsBefore && !c.runsBefore.has(app.selected.runs),
      link: (_c, app) => ({ run: app.selected.runs }),
    },
    {
      id: 'watch-run',
      chapter: 'run',
      title: 'Watch it run',
      target: '[data-tour="run-steps"]',
      where: atRun,
      wait: true,
      watch: [
        { target: '[data-tour="run-progress"]', label: 'progress' },
        { target: () => railRow(app.selected.runs)(), label: 'its state' },
      ],
      body: [
        'Two AOIs take under an hour on a desktop. Most fetch steps wait on a remote server, so many run at once.',
        'A source that needs a login, has moved or times out is recorded as a gap, not a failure. The run completes with the sources that answered.',
      ],
      do: 'wait for the run to complete',
      doneText: 'completed',
      done: (_c, app, links) => app.runs.find((r) => runId(r) === (links.run ?? app.selected.runs))?.state === 'completed',
      waiting: 'Open the run from the Runs tab.',
    },
    {
      id: 'collect',
      chapter: 'results',
      title: 'Collect the results',
      target: '[data-tour="collect"]',
      placement: 'top',
      where: atRun,
      wait: true,
      watch: [{ target: '[data-tour="run-results"]', label: 'results land here' }],
      body: ['Results stay in the worker\'s home until you collect them into this project.'],
      do: 'click `collect results`',
      done: () => !!$('[data-tour="results-collected"]'),
      waiting: 'Collect is on the run\'s page, under results. If it reported an error, read it there, then press next.',
    },
    {
      id: 'coverage',
      chapter: 'results',
      title: 'Open the coverage matrix',
      target: '[data-tour="run-results"]',
      placement: 'top',
      where: atRun,
      body: [
        'The dataset folder is under `geoquery-dataset`. `integrated/coverage.csv` has one row per AOI and one column per source: `found`, `unavailable` or `not-attempted`.',
        'Each source that found data has its own CSV, grouped by feature family. `_logs/gaps.csv` says why each empty cell is empty, and the folder\'s `README.md` lists every file.',
      ],
      do: 'open `coverage.csv` in the file tree',
      doneText: 'opened',
      done: () => /coverage/i.test($('[data-tour="run-results"] .row.sel')?.textContent ?? ''),
      dim: false,
    },

    {
      id: 'outro',
      chapter: 'done',
      title: 'Your own AOIs next',
      body: [
        'Give the same workflow your own KML or GeoJSON, solve and run again. Untick sources in both sets to run fewer.',
        'For many AOIs, run it on a server: deploy a worker there from the SSH tab and pick it at the run step.',
      ],
      dim: false,
    },
  ],
}
