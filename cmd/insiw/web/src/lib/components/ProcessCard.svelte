<script>
  import StatusBadge from './StatusBadge.svelte';
  import { formatBytes } from '../api.js';

  let { process } = $props();
</script>

<div class="card">
  <div class="row" style="justify-content:space-between;">
    <strong class="mono">{process.name}</strong>
    <StatusBadge running={process.running} state={process.state} />
  </div>
  <p class="muted mono">pid {process.pid || '—'} · {formatBytes(process.rssBytes)} · {Number(process.cpuPercent || 0).toFixed(1)}% cpu</p>
  <p class="mono muted">{(process.args || []).join(' ')}</p>
</div>
