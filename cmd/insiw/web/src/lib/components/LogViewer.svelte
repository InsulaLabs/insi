<script>
  let { logs = [], fill = false } = $props();
  let el = $state(null);

  $effect(() => {
    logs;
    if (el) el.scrollTop = el.scrollHeight;
  });
</script>

<div class={fill ? 'log-viewer fill' : 'log-viewer'} bind:this={el}>
  {#if logs.length === 0}
    <div class="empty">No output yet.</div>
  {:else}
    {#each logs as line}
      <div class={line.stream}>{line.text}</div>
    {/each}
  {/if}
</div>
