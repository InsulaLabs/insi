<script>
  import LogViewer from './LogViewer.svelte';
  import NodeStatCard from './NodeStatCard.svelte';
  import ResourceChart from './ResourceChart.svelte';
  import StatusBadge from './StatusBadge.svelte';
  import Subnav from './Subnav.svelte';
  import { isRunning, liveCpu, liveMemory, livePid } from '../stats.js';

  const tabs = [
    { id: 'graphs', label: 'Graphs' },
    { id: 'overview', label: 'Overview' },
    { id: 'logs', label: 'Logs' }
  ];

  let {
    node,
    nodes = [],
    logs = [],
    busy = false,
    tab = 'graphs',
    onTab,
    onBack,
    onFocus,
    onHover,
    onLeave,
    onStart,
    onStop,
    onPing
  } = $props();

  const running = $derived(isRunning(node));
  const metrics = $derived(node?.process?.metrics || []);
  const others = $derived(nodes.filter((item) => item.id !== node?.id));
</script>

{#if node}
  <div class="node-focus stack">
    <div class="row" style="justify-content:space-between;">
      <button class="btn secondary" type="button" onclick={() => onBack?.()}>All nodes</button>
      <div class="row">
        <StatusBadge running={node.process?.running} state={node.process?.state} />
        {#if node.leader}
          <span class="leader-mark">leader</span>
        {/if}
      </div>
    </div>

    {#if others.length}
      <div class="node-compare-strip">
        {#each others as other}
          <NodeStatCard
            node={other}
            compact
            onFocus={onFocus}
            {onHover}
            {onLeave}
          />
        {/each}
      </div>
    {/if}

    <div class="node-focus-stats">
      <div class="card">
        <span class="muted">Memory</span>
        <strong class="stat-hero">{liveMemory(node)}</strong>
      </div>
      <div class="card">
        <span class="muted">CPU</span>
        <strong class="stat-hero">{liveCpu(node)}</strong>
      </div>
      <div class="card">
        <span class="muted">PID</span>
        <strong class="stat-hero mono">{livePid(node)}</strong>
      </div>
      <div class="card">
        <span class="muted">Binding</span>
        <strong class="stat-hero mono">{node.publicBinding}</strong>
      </div>
    </div>

    <div class="stats-layout">
      <Subnav items={tabs} value={tab} onChange={onTab} />
      <div class="stack">
        {#if tab === 'overview'}
          <div class="card stack">
            <div class="row" style="justify-content:space-between;">
              <StatusBadge running={node.process?.running} state={node.process?.state} />
              <span class="mono">pid {livePid(node)}</span>
            </div>
            <p class="muted">{node.publicBinding} · {node.process?.name || 'no process'}</p>
            <div class="row">
              <button class="btn" disabled={busy} onclick={() => onStart?.(node.id)}>Start</button>
              <button class="btn secondary" disabled={busy} onclick={() => onStop?.(node.id)}>Stop</button>
              <button class="btn secondary" disabled={busy} onclick={() => onPing?.(node.id)}>Ping</button>
            </div>
          </div>
        {:else if tab === 'logs'}
          <div class="card">
            <LogViewer {logs} fill />
          </div>
        {:else}
          <div class="card stack">
            <div class="row">
              <button class="btn" disabled={busy} onclick={() => onStart?.(node.id)}>Start</button>
              <button class="btn secondary" disabled={busy} onclick={() => onStop?.(node.id)}>Stop</button>
              <button class="btn secondary" disabled={busy} onclick={() => onPing?.(node.id)}>Ping</button>
            </div>
            <div class="focus-charts">
              <ResourceChart {metrics} metric="memory" {running} {node} />
              <ResourceChart {metrics} metric="cpu" {running} {node} />
            </div>
          </div>
        {/if}
      </div>
    </div>
  </div>
{/if}
