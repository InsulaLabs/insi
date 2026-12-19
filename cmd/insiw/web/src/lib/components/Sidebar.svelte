<script>
  let { page, collapsed = false, onNavigate, onToggle, clusterPath } = $props();

  const items = [
    { id: 'cluster', label: 'Cluster', short: 'Cl' },
    { id: 'nodes', label: 'Nodes', short: 'Nd' },
    { id: 'keys', label: 'Keys', short: 'Ky' },
    { id: 'console', label: 'Console', short: 'Cn' },
    { id: 'activity', label: 'Activity', short: 'Ac' }
  ];
</script>

<aside class={collapsed ? 'sidebar collapsed' : 'sidebar'}>
  <div class="sidebar-top">
    {#if !collapsed}
      <div class="brand">
        Insiw
        <small>Local developer panel</small>
      </div>
    {/if}
    <button class="nav-toggle" type="button" onclick={onToggle} aria-label={collapsed ? 'Expand navigation' : 'Collapse navigation'}>
      {collapsed ? '›' : '‹'}
    </button>
  </div>
  <nav class="nav">
    {#each items as item}
      <button
        class={page === item.id ? 'active' : ''}
        title={item.label}
        onclick={() => onNavigate(item.id)}
      >{collapsed ? item.short : item.label}</button>
    {/each}
  </nav>
  {#if !collapsed}
    <div class="sidebar-path">{clusterPath || 'No cluster loaded'}</div>
  {/if}
</aside>
