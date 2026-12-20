<script>
  let { running = false, state = '' } = $props();
  const label = $derived(running ? (state || 'running') : (state || 'stopped'));
</script>

<span class={['badge', running ? 'running' : 'stopped']}>{label}</span>
