<script>
  import { api } from '../lib/api.svelte.js'

  // Follows a background job over server-sent events. The stream replays what
  // has already happened before following, so opening this late still shows the
  // whole job rather than only what comes next.
  //
  // `header` is off for a caller that draws its own heading around this --
  // the workflow page's plan card puts it behind a `<details>` and reads
  // `status` back (bindable) to paint its own summary's tag, rather than
  // showing "log" twice.
  let {
    jobId = null,
    onend,
    header = true,
    status = $bindable(null),
    phase = $bindable(null),
    fraction = $bindable(null),
    tour = null,
  } = $props()
  let lines = $state([])
  let box = $state(null)

  $effect(() => {
    const id = jobId
    if (!id) return
    lines = []
    status = 'running'
    phase = null
    fraction = null
    const stop = api.stream(
      id,
      (line) => {
        // A phase marker is progress-bar signal, not log content -- the
        // caller reads it back through the bindable rather than seeing it
        // printed, the same way `status` never shows up as a log line either.
        // `PHASE:name` or `PHASE:name:i/n` -- the latter says how far through
        // the phase's own steps the job is.
        const marker = /^PHASE:(\w+)(?::(\d+)\/(\d+))?$/.exec(line)
        if (marker) {
          phase = marker[1]
          fraction = marker[2] ? Number(marker[2]) / Number(marker[3]) : null
          return
        }
        lines = [...lines.slice(-2000), line]
        queueMicrotask(() => box && (box.scrollTop = box.scrollHeight))
      },
      // `onend` runs to completion before `status` flips: `status` is what
      // un-disables the solve button and stops the spinner, and a caller's
      // `onend` is what brings the rest of the page (the diagram, the recipe)
      // up to date with what this job just did. Flipping `status` first says
      // "done" a full render cycle before the page actually is.
      async (summary) => {
        await onend?.(summary)
        status = summary?.status ?? 'done'
      },
    )
    return stop
  })
</script>

{#if jobId}
  <div class="col" data-tour={tour}>
    {#if header}
      <div class="spread">
        <h3>log</h3>
        <span class="tag" class:ok={status === 'done'} class:bad={status === 'failed'}>
          {status ?? ''}
        </span>
      </div>
    {/if}
    <pre class="log" bind:this={box}>{lines.join('\n') || 'waiting…'}</pre>
  </div>
{/if}
