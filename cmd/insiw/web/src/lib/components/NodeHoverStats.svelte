<script>
  import StatusBadge from './StatusBadge.svelte';
  import { lastSampleTime, liveCpu, liveMemory, livePid } from '../stats.js';

  let { node = null, x = 0, y = 0 } = $props();
</script>

{#if node}
  <div class="node-hover" style="left:{x}px;top:{y}px;" role="tooltip">
    <div class="node-hover-head">
      <strong>{node.id}</strong>
      <StatusBadge running={node.process?.running} state={node.process?.state} />
    </div>
    {#if node.leader}
      <p class="muted">Configured default leader</p>
    {/if}
    <dl>
      <div>
        <dt>Memory</dt>
        <dd>{liveMemory(node)}</dd>
      </div>
      <div>
        <dt>CPU</dt>
        <dd>{liveCpu(node)}</dd>
      </div>
      <div>
        <dt>PID</dt>
        <dd class="mono">{livePid(node)}</dd>
      </div>
      <div>
        <dt>Binding</dt>
        <dd class="mono">{node.publicBinding || '—'}</dd>
      </div>
      <div>
        <dt>Last sample</dt>
        <dd>{lastSampleTime(node)}</dd>
      </div>
    </dl>
  </div>
{/if}
