<script>
  import { onMount } from 'svelte';
  import Sidebar from './lib/components/Sidebar.svelte';
  import StatusBadge from './lib/components/StatusBadge.svelte';
  import ProcessCard from './lib/components/ProcessCard.svelte';
  import LogViewer from './lib/components/LogViewer.svelte';
  import NodeGraph from './lib/components/NodeGraph.svelte';
  import NodeHoverStats from './lib/components/NodeHoverStats.svelte';
  import NodeStatCard from './lib/components/NodeStatCard.svelte';
  import NodeFocus from './lib/components/NodeFocus.svelte';
  import CommandForm from './lib/components/CommandForm.svelte';
  import KeyTable from './lib/components/KeyTable.svelte';
  import ConfirmDialog from './lib/components/ConfirmDialog.svelte';
  import Toasts from './lib/components/Toasts.svelte';
  import { api } from './lib/api.js';

  const NAV_KEY = 'insiw.navCollapsed';
  const NARROW = 960;
  const METRIC_RING = 180;

  let status = $state(null);
  let cluster = $state(null);
  let nodes = $state([]);
  let keys = $state([]);
  let processes = $state([]);
  let page = $state('cluster');
  let selectedNode = $state('');
  let focusedNode = $state('');
  let nodeLogs = $state([]);
  let pathInput = $state('');
  let busy = $state(false);
  let toasts = $state([]);
  let drawerOpen = $state(false);
  let confirm = $state({ open: false, title: '', body: '', action: null });
  let navCollapsed = $state(false);
  let statsTab = $state('graphs');
  let hoverId = $state('');
  let hoverPos = $state({ x: 0, y: 0 });

  let identity = $state('root');
  let target = $state('');
  let command = $state('ping');
  let args = $state('');
  let raw = $state('');
  let consoleResult = $state(null);
  let subscribeName = $state('');
  let subscribeLogs = $state([]);

  let newKeyName = $state('');
  let revealed = $state('');
  let limitsText = $state('');
  let limitForm = $state({ disk: '', mem: '', events: '', subs: '', rpsData: '', rpsEvent: '' });
  let limitsTarget = $state('');

  const focused = $derived(nodes.find((node) => node.id === focusedNode) || null);
  const hoverNode = $derived(nodes.find((node) => node.id === hoverId) || null);

  function toast(message) {
    toasts = [...toasts, message];
    setTimeout(() => {
      toasts = toasts.slice(1);
    }, 3200);
  }

  function persistNav(collapsed) {
    navCollapsed = collapsed;
    try {
      localStorage.setItem(NAV_KEY, collapsed ? '1' : '0');
    } catch {
      // Ignore storage failures in private browsing.
    }
  }

  function applyNavPreference() {
    try {
      const stored = localStorage.getItem(NAV_KEY);
      if (window.innerWidth <= NARROW) {
        navCollapsed = true;
        return;
      }
      if (stored === '1' || stored === '0') {
        navCollapsed = stored === '1';
        return;
      }
    } catch {
      // Fall through to viewport default.
    }
    navCollapsed = window.innerWidth <= NARROW;
  }

  function placeHover(pos) {
    const width = 220;
    const height = 210;
    let x = pos.x;
    let y = pos.y;
    if (x + width > window.innerWidth - 12) {
      x = Math.max(12, (pos.left ?? x) - width - 8);
    }
    if (y + height > window.innerHeight - 12) {
      y = Math.max(12, window.innerHeight - height - 12);
    }
    hoverPos = {
      x: Math.min(Math.max(12, x), window.innerWidth - width - 12),
      y: Math.min(Math.max(12, y), window.innerHeight - height - 12)
    };
  }

  function showNodeHover(id, pos) {
    hoverId = id;
    placeHover(pos);
  }

  function hideNodeHover() {
    hoverId = '';
  }

  async function loadFocusedLogs(id) {
    if (!id) {
      nodeLogs = [];
      return;
    }
    const logs = await api.nodeLogs(id);
    nodeLogs = logs.logs || [];
  }

  async function focusNode(id) {
    focusedNode = id;
    selectedNode = id;
    target = id;
    statsTab = 'graphs';
    hideNodeHover();
    try {
      await loadFocusedLogs(id);
    } catch (err) {
      toast(err.message);
    }
  }

  function clearFocus() {
    focusedNode = '';
    hideNodeHover();
  }

  function applyMetric(payload) {
    nodes = nodes.map((node) => {
      if (node.process?.name !== payload.name) return node;
      const point = {
        time: payload.time,
        rssBytes: payload.rssBytes,
        cpuPercent: payload.cpuPercent
      };
      const metrics = [...(node.process.metrics || []), point].slice(-METRIC_RING);
      return {
        ...node,
        process: {
          ...node.process,
          pid: payload.pid || node.process.pid,
          rssBytes: payload.rssBytes,
          cpuPercent: payload.cpuPercent,
          metrics
        }
      };
    });
  }

  async function refresh() {
    status = await api.status();
    if (!status.clusterSet) {
      cluster = null;
      nodes = [];
      focusedNode = '';
      return;
    }
    cluster = await api.cluster();
    const nodeRes = await api.nodes();
    nodes = nodeRes.nodes || [];
    if (!selectedNode && nodes[0]) selectedNode = nodes[0].id;
    if (focusedNode && !nodes.some((node) => node.id === focusedNode)) focusedNode = '';
    if (!target && cluster.defaultLeader) target = cluster.defaultLeader;
    const keyRes = await api.keys();
    keys = keyRes.keys || [];
    const procRes = await api.processes();
    processes = procRes.processes || [];
    if (focusedNode) {
      await loadFocusedLogs(focusedNode);
    }
  }

  async function withBusy(fn) {
    busy = true;
    try {
      await fn();
      await refresh();
    } catch (err) {
      toast(err.message);
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    applyNavPreference();
    let lastWidth = window.innerWidth;
    const onResize = () => {
      const width = window.innerWidth;
      if (width <= NARROW && lastWidth > NARROW) navCollapsed = true;
      lastWidth = width;
    };
    window.addEventListener('resize', onResize);
    refresh().catch((err) => toast(err.message));
    const source = new EventSource('/api/events');
    source.addEventListener('process', () => refresh().catch(() => {}));
    source.addEventListener('log', (event) => {
      const payload = JSON.parse(event.data);
      if (focused && payload.name === focused.process?.name) {
        nodeLogs = [...nodeLogs, payload].slice(-2000);
      }
      if (subscribeName && payload.name === subscribeName) {
        subscribeLogs = [...subscribeLogs, payload].slice(-2000);
      }
    });
    source.addEventListener('metrics', (event) => {
      try {
        applyMetric(JSON.parse(event.data));
      } catch {
        // Ignore malformed metric events.
      }
    });
    const timer = setInterval(() => refresh().catch(() => {}), 4000);
    return () => {
      window.removeEventListener('resize', onResize);
      source.close();
      clearInterval(timer);
    };
  });

  async function loadPath() {
    await withBusy(async () => {
      cluster = await api.loadPath(pathInput);
    });
  }

  async function uploadFile(event) {
    const file = event.target.files?.[0];
    if (!file) return;
    await withBusy(async () => {
      cluster = await api.upload(file);
    });
  }

  function commandArgs() {
    if (raw.trim()) return raw.trim().split(/\s+/);
    const extra = args.trim() ? args.trim().split(/\s+/) : [];
    if (command === 'iterate' || command === 'cache') return [command, ...extra];
    return [command, ...extra];
  }

  async function runConsole() {
    await withBusy(async () => {
      const argv = commandArgs();
      if (argv[0] === 'subscribe') {
        const topic = argv[1] || args.trim();
        const snap = await api.subscribe({ identity, target, topic });
        subscribeName = snap.name;
        subscribeLogs = [];
        toast(`Subscribed as ${snap.name}`);
        return;
      }
      consoleResult = await api.run({ identity, target, args: argv });
    });
  }

  async function createKey() {
    await withBusy(async () => {
      const created = await api.createKey(newKeyName, target);
      revealed = created.key;
      newKeyName = '';
      toast(`Created ${created.name}`);
    });
  }

  function askDelete(name) {
    confirm = {
      open: true,
      title: 'Delete API key',
      body: `Delete ${name} from the cluster and keys.json?`,
      action: async () => {
        confirm.open = false;
        await withBusy(async () => {
          await api.deleteKey(name);
        });
      }
    };
  }
</script>

<Toasts {toasts} />
<ConfirmDialog
  open={confirm.open}
  title={confirm.title}
  body={confirm.body}
  confirmLabel="Delete"
  onConfirm={() => confirm.action?.()}
  onCancel={() => confirm = { ...confirm, open: false }}
/>

{#if !status?.clusterSet}
  <div class="setup">
    <div class="setup-card stack">
      <div>
        <div class="brand" style="color:#111;letter-spacing:0.18em;text-transform:uppercase;">Insiw</div>
        <h1 style="margin:8px 0 0;">Load a cluster</h1>
        <p class="muted">This panel runs your local insid and insic binaries. No login.</p>
      </div>
      <div class="card">
        <p class="mono">INSID_BIN {status?.insidBin || '…'}</p>
        <p class="mono">INSIC_BIN {status?.insicBin || '…'}</p>
      </div>
      <label class="field">
        <span>Cluster YAML path</span>
        <input bind:value={pathInput} placeholder="/absolute/or/relative/cluster.yaml" />
      </label>
      <div class="row">
        <button class="btn" disabled={busy || !pathInput} onclick={loadPath}>Load path</button>
        <label class="btn secondary" style="display:inline-block;">
          Upload YAML
          <input type="file" accept=".yaml,.yml" hidden onchange={uploadFile} />
        </label>
      </div>
    </div>
  </div>
{:else}
  <div class={navCollapsed ? 'app-shell nav-collapsed' : 'app-shell nav-expanded-mobile'}>
    <Sidebar
      {page}
      collapsed={navCollapsed}
      clusterPath={cluster?.configPath}
      onNavigate={(id) => { page = id; hideNodeHover(); }}
      onToggle={() => persistNav(!navCollapsed)}
    />
    <main class="main">
      {#if page === 'cluster'}
        <div class="page-head">
          <div>
            <h1>Cluster</h1>
            <p>{cluster.defaultLeader} is the configured default leader · {cluster.insiHome}</p>
          </div>
          <div class="row">
            <button class="btn" disabled={busy} onclick={() => withBusy(() => api.startAll())}>Start all</button>
            <button class="btn secondary" disabled={busy} onclick={() => withBusy(() => api.stopAll())}>Stop all</button>
            <button class="btn ghost" disabled={busy} onclick={() => withBusy(() => api.hostAll())}>Host all</button>
            <button class="btn ghost" disabled={busy} onclick={() => withBusy(() => api.unload())}>Unload</button>
          </div>
        </div>
        <div class="grid-2">
          <div class="card">
            <NodeGraph {nodes} selected={selectedNode} onSelect={(id) => { selectedNode = id; target = id; drawerOpen = true; }} />
          </div>
          <div class="stack">
            {#each nodes as node}
              <div class="card">
                <div class="row" style="justify-content:space-between;">
                  <strong>{node.id}</strong>
                  <StatusBadge running={node.process?.running} state={node.process?.state} />
                </div>
                <p class="muted mono">{node.publicBinding} · pid {node.process?.pid || '—'}</p>
                <div class="row">
                  <button class="btn" disabled={busy} onclick={() => withBusy(() => api.startNode(node.id))}>Run as</button>
                  <button class="btn secondary" disabled={busy} onclick={() => withBusy(() => api.stopNode(node.id))}>Stop</button>
                  <button class="btn ghost" onclick={() => { page = 'nodes'; focusNode(node.id); }}>Details</button>
                </div>
              </div>
            {:else}
              <div class="card empty-state">No nodes in this cluster.</div>
            {/each}
          </div>
        </div>
      {/if}

      {#if page === 'nodes'}
        <div class="page-head">
          <div>
            <h1>{focused ? `Node ${focused.id}` : 'Nodes'}</h1>
            <p>
              {#if focused}
                Focused process stats, resource graphs, and logs.
              {:else}
                Live memory and CPU for every node. Hover for details, click to focus.
              {/if}
            </p>
          </div>
          {#if !focused}
            <div class="row">
              <button class="btn" disabled={busy} onclick={() => withBusy(() => api.startAll())}>Start all</button>
              <button class="btn secondary" disabled={busy} onclick={() => withBusy(() => api.stopAll())}>Stop all</button>
            </div>
          {/if}
        </div>
        {#if status?.hostMode}
          <p class="host-mode-note">Host mode is running one shared insid process, so every node reports the same CPU and memory.</p>
        {/if}
        {#if focused}
          <NodeFocus
            node={focused}
            {nodes}
            logs={nodeLogs}
            {busy}
            tab={statsTab}
            onTab={(id) => statsTab = id}
            onBack={clearFocus}
            onFocus={focusNode}
            onHover={showNodeHover}
            onLeave={hideNodeHover}
            onStart={(id) => withBusy(() => api.startNode(id))}
            onStop={(id) => withBusy(() => api.stopNode(id))}
            onPing={(id) => withBusy(async () => { consoleResult = await api.pingNode(id); page = 'console'; })}
          />
        {:else if nodes.length}
          <div class="node-stat-grid">
            {#each nodes as node}
              <NodeStatCard
                {node}
                selected={selectedNode === node.id}
                onFocus={focusNode}
                onHover={showNodeHover}
                onLeave={hideNodeHover}
              />
            {/each}
          </div>
        {:else}
          <div class="card empty-state">No nodes in this cluster.</div>
        {/if}
      {/if}

      {#if page === 'keys'}
        <div class="page-head">
          <div>
            <h1>API keys</h1>
            <p>Names live in keys.json. Cluster mutations run through insic --root.</p>
          </div>
        </div>
        <div class="card stack">
          <div class="row">
            <input bind:value={newKeyName} placeholder="key name" />
            <button class="btn" disabled={busy || !newKeyName} onclick={createKey}>Create</button>
          </div>
          {#if revealed}
            <p class="mono">Created key: {revealed}</p>
          {/if}
          <KeyTable
            {keys}
            onReveal={async (name) => { const rec = await api.revealKey(name); revealed = rec.key; }}
            onVerify={(name) => withBusy(async () => { consoleResult = await api.verifyKey(name); page = 'console'; })}
            onLimits={async (name) => { limitsTarget = name; const res = await api.keyLimits(name); limitsText = `${res.stdout}\n${res.stderr}`; }}
            onDelete={askDelete}
          />
          {#if limitsTarget}
            <div class="stack">
              <strong>Limits for {limitsTarget}</strong>
              <pre class="mono">{limitsText}</pre>
              <div class="row">
                <input bind:value={limitForm.disk} placeholder="disk bytes" />
                <input bind:value={limitForm.mem} placeholder="mem bytes" />
                <input bind:value={limitForm.events} placeholder="events" />
                <input bind:value={limitForm.subs} placeholder="subs" />
                <input bind:value={limitForm.rpsData} placeholder="rps data" />
                <input bind:value={limitForm.rpsEvent} placeholder="rps event" />
                <button class="btn" disabled={busy} onclick={() => withBusy(async () => {
                  const payload = {};
                  for (const [k, v] of Object.entries(limitForm)) {
                    if (v !== '') payload[k] = Number(v);
                  }
                  const res = await api.setLimits(limitsTarget, payload);
                  limitsText = `${res.stdout}\n${res.stderr}`;
                })}>Update limits</button>
              </div>
            </div>
          {/if}
        </div>
      {/if}

      {#if page === 'console'}
        <div class="page-head">
          <div>
            <h1>Console</h1>
            <p>Launch insic with a stored key or the system root identity.</p>
          </div>
        </div>
        <div class="grid-2">
          <div class="card">
            <CommandForm
              {nodes}
              {keys}
              bind:identity
              bind:target
              bind:command
              bind:args
              bind:raw
              onRun={runConsole}
              onSubscribe={runConsole}
            />
          </div>
          <div class="stack">
            {#if consoleResult}
              <div class="card">
                <p class="mono muted">{(consoleResult.command || []).join(' ')}</p>
                <p>exit {consoleResult.exitCode}</p>
                <pre class="mono">{consoleResult.stdout}</pre>
                <pre class="mono muted">{consoleResult.stderr}</pre>
              </div>
            {:else if !subscribeName}
              <div class="card empty-state">Run a command to see insic output here.</div>
            {/if}
            {#if subscribeName}
              <div class="card stack">
                <div class="row" style="justify-content:space-between;">
                  <strong class="mono">{subscribeName}</strong>
                  <button class="btn secondary" onclick={() => withBusy(() => api.stopSubscribe(subscribeName).then(() => subscribeName = ''))}>Stop subscribe</button>
                </div>
                <LogViewer logs={subscribeLogs} />
              </div>
            {/if}
          </div>
        </div>
      {/if}

      {#if page === 'activity'}
        <div class="page-head">
          <div>
            <h1>Activity</h1>
            <p>Supervised insid and insic processes.</p>
          </div>
        </div>
        <div class="stack">
          {#each processes as process}
            <ProcessCard {process} />
          {:else}
            <div class="card empty-state">No managed processes.</div>
          {/each}
        </div>
      {/if}
    </main>
  </div>
{/if}

{#if page === 'nodes'}
  <NodeHoverStats node={hoverNode} x={hoverPos.x} y={hoverPos.y} />
{/if}

{#if drawerOpen}
  <div class="overlay" role="presentation" onclick={() => drawerOpen = false} onkeydown={(e) => { if (e.key === 'Escape') drawerOpen = false; }}></div>
  <aside class="drawer stack">
    <h2 style="margin:0;">{selectedNode}</h2>
    <p class="muted">Send a command to this node.</p>
    <CommandForm
      {nodes}
      {keys}
      bind:identity
      bind:target
      bind:command
      bind:args
      bind:raw
      onRun={async () => { drawerOpen = false; page = 'console'; await runConsole(); }}
      onSubscribe={async () => { drawerOpen = false; page = 'console'; await runConsole(); }}
    />
    <button class="btn secondary" onclick={() => drawerOpen = false}>Close</button>
  </aside>
{/if}
