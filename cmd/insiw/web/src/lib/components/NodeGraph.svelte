<script>
  import NodeHoverStats from './NodeHoverStats.svelte';
  import { liveCpu, liveMemory } from '../stats.js';

  let { nodes = [], selected = '', onSelect } = $props();

  let svgEl = $state(null);
  let hoverId = $state('');
  let hoverPos = $state({ x: 0, y: 0 });

  const layout = $derived.by(() => {
    const count = Math.max(nodes.length, 1);
    return nodes.map((node, i) => {
      const angle = (Math.PI * 2 * i) / count - Math.PI / 2;
      const cx = 320 + Math.cos(angle) * (count === 1 ? 0 : 168);
      const cy = 150 + Math.sin(angle) * (count === 1 ? 0 : 88);
      return { ...node, cx, cy };
    });
  });

  const hoverNode = $derived(layout.find((node) => node.id === hoverId) || null);

  function placeHover(node) {
    if (!svgEl || !node) return;
    const rect = svgEl.getBoundingClientRect();
    const x = rect.left + (node.cx / 640) * rect.width + 28;
    const y = rect.top + (node.cy / 320) * rect.height - 16;
    hoverPos = {
      x: Math.min(x, window.innerWidth - 240),
      y: Math.min(Math.max(12, y), window.innerHeight - 220)
    };
  }

  function showHover(node) {
    hoverId = node.id;
    placeHover(node);
  }

  function hideHover() {
    hoverId = '';
  }
</script>

<div class="node-graph-wrap">
  <svg
    class="node-graph"
    viewBox="0 0 640 320"
    role="img"
    aria-label="Cluster nodes"
    bind:this={svgEl}
  >
    {#each layout as node, i}
      {#if i > 0}
        <line
          x1={layout[0].cx}
          y1={layout[0].cy}
          x2={node.cx}
          y2={node.cy}
          stroke={node.process?.running && layout[0].process?.running ? '#8a8a84' : '#d4d4ce'}
          stroke-width="1.5"
        />
      {/if}
    {/each}
    {#each layout as node}
      <g
        class="node-graph-node"
        style="cursor:pointer"
        role="button"
        tabindex="0"
        aria-label="{node.id} {node.process?.running ? 'running' : 'stopped'}"
        onclick={() => onSelect(node.id)}
        onkeydown={(e) => { if (e.key === 'Enter' || e.key === ' ') onSelect(node.id); }}
        onmouseenter={() => showHover(node)}
        onmouseleave={hideHover}
        onfocus={() => showHover(node)}
        onblur={hideHover}
      >
        {#if node.leader}
          <circle
            cx={node.cx}
            cy={node.cy}
            r={selected === node.id ? 42 : 38}
            fill="none"
            stroke="#111"
            stroke-width="1.5"
            stroke-dasharray="4 3"
          />
        {/if}
        <circle
          cx={node.cx}
          cy={node.cy}
          r={selected === node.id ? 34 : 30}
          fill={node.process?.running ? '#111' : '#fff'}
          stroke="#111"
          stroke-width={selected === node.id ? 3 : 1.5}
        />
        <text
          x={node.cx}
          y={node.cy + 4}
          text-anchor="middle"
          fill={node.process?.running ? '#fff' : '#111'}
          font-size="12"
        >{node.id}</text>
        <text x={node.cx} y={node.cy + 52} text-anchor="middle" fill="#161616" font-size="11">
          {node.process?.running ? 'running' : 'stopped'}{node.leader ? ' · leader' : ''}
        </text>
        <text x={node.cx} y={node.cy + 68} text-anchor="middle" fill="#5f5f5b" font-size="11">
          {liveMemory(node)} · {liveCpu(node)}
        </text>
      </g>
    {/each}
  </svg>
</div>

<NodeHoverStats node={hoverNode} x={hoverPos.x} y={hoverPos.y} />
