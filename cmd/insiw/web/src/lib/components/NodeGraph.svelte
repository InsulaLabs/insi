<script>
  let { nodes = [], selected = '', onSelect } = $props();

  const layout = $derived.by(() => {
    const count = Math.max(nodes.length, 1);
    return nodes.map((node, i) => {
      const angle = (Math.PI * 2 * i) / count - Math.PI / 2;
      const cx = 320 + Math.cos(angle) * (count === 1 ? 0 : 150);
      const cy = 140 + Math.sin(angle) * (count === 1 ? 0 : 80);
      return { ...node, cx, cy };
    });
  });
</script>

<svg class="node-graph" viewBox="0 0 640 280" role="img" aria-label="Cluster nodes">
  {#each layout as node, i}
    {#if i > 0}
      <line x1={layout[0].cx} y1={layout[0].cy} x2={node.cx} y2={node.cy} stroke="#cfcfc8" />
    {/if}
  {/each}
  {#each layout as node}
    <g style="cursor:pointer" role="button" tabindex="0" onclick={() => onSelect(node.id)} onkeydown={(e) => { if (e.key === 'Enter' || e.key === ' ') onSelect(node.id); }}>
      <circle
        cx={node.cx}
        cy={node.cy}
        r={selected === node.id ? 34 : 30}
        fill={node.process?.running ? '#111' : '#fff'}
        stroke="#111"
        stroke-width={node.leader ? 3 : 1.5}
      />
      <text
        x={node.cx}
        y={node.cy + 4}
        text-anchor="middle"
        fill={node.process?.running ? '#fff' : '#111'}
        font-size="12"
      >{node.id}</text>
      <text x={node.cx} y={node.cy + 50} text-anchor="middle" fill="#666" font-size="11">
        {node.process?.running ? 'running' : 'stopped'}{node.leader ? ' · leader' : ''}
      </text>
    </g>
  {/each}
</svg>
