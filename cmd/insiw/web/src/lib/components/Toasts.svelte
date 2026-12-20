<script>
  let { toasts = [] } = $props();
</script>

<div class="toast-stack">
  {#each toasts as toast}
    <div class="toast">{toast}</div>
  {/each}
</div>
