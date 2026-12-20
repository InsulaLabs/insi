<script>
  import ResourceChart from './ResourceChart.svelte';
  import StatusBadge from './StatusBadge.svelte';
  import { isRunning, liveCpu, liveMemory, livePid } from '../stats.js';

  let {
    node,
    compact = false,
    selected = false,
    onFocus,
    onHover,
    onLeave
  } = $props();

  const running = $derived(isRunning(node));
  const metrics = $derived(node.process?.metrics || []);

  function hoverFromEvent(event) {
    const rect = event.currentTarget.getBoundingClientRect();
    onHover?.(node.id, {
      x: rect.right + 8,
      y: rect.top,
      left: rect.left,
      right: rect.right,
      top: rect.top,
      bottom: rect.bottom
    });
  }
</script>

<button
  type="button"
  class={['node-stat-card', compact ? 'compact' : '', selected ? 'selected' : '']}
  onclick={() => onFocus?.(node.id)}
  onmouseenter={hoverFromEvent}
  onmouseleave={() => onLeave?.()}
  onfocus={hoverFromEvent}
  onblur={() => onLeave?.()}
>
  <div class="row" style="justify-content:space-between;">
    <div class="node-stat-title">
      <strong>{node.id}</strong>
      {#if node.leader}
        <span class="leader-mark">leader</span>
      {/if}
    </div>
    <StatusBadge running={node.process?.running} state={node.process?.state} />
  </div>

  <div class="node-stat-metrics">
    <div>
      <span>Memory</span>
      <strong>{liveMemory(node)}</strong>
    </div>
    <div>
      <span>CPU</span>
      <strong>{liveCpu(node)}</strong>
    </div>
    <div>
      <span>PID</span>
      <strong class="mono">{livePid(node)}</strong>
    </div>
  </div>

  {#if !compact}
    <p class="muted mono">{node.publicBinding}</p>
    <div class="spark-pair">
      <div>
        <span class="spark-label">Memory</span>
        <ResourceChart {metrics} metric="memory" mode="sparkline" {running} {node} />
      </div>
      <div>
        <span class="spark-label">CPU</span>
        <ResourceChart {metrics} metric="cpu" mode="sparkline" {running} {node} />
      </div>
    </div>
  {/if}
</button>
