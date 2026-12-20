<script>
  let { nodes = [], keys = [], identity = $bindable('root'), target = $bindable(''), command = $bindable('ping'), args = $bindable(''), raw = $bindable(''), onRun, onSubscribe } = $props();

  const commands = [
    'ping', 'get', 'set', 'setnx', 'cas', 'bump', 'delete', 'iterate',
    'cache', 'publish', 'subscribe', 'purge', 'shake', 'join',
    'api', 'alias', 'admin', 'ext'
  ];

  function submit(event) {
    event.preventDefault();
    if (command === 'subscribe' && !raw.trim()) {
      onSubscribe?.();
      return;
    }
    onRun?.();
  }
</script>

<form class="stack" onsubmit={submit}>
  <div class="row">
    <label class="field" style="flex:1">
      <span>Identity</span>
      <select bind:value={identity}>
        <option value="root">System root</option>
        {#each keys as key}
          <option value={key.name}>{key.name}</option>
        {/each}
      </select>
    </label>
    <label class="field" style="flex:1">
      <span>Target node</span>
      <select bind:value={target}>
        {#each nodes as node}
          <option value={node.id}>{node.id}</option>
        {/each}
      </select>
    </label>
  </div>
  <div class="row">
    <label class="field" style="flex:1">
      <span>Command</span>
      <select bind:value={command}>
        {#each commands as item}
          <option value={item}>{item}</option>
        {/each}
      </select>
    </label>
    <label class="field" style="flex:2">
      <span>Arguments</span>
      <input bind:value={args} placeholder="key value, topic, prefix..." />
    </label>
  </div>
  <label class="field">
    <span>Raw argv (overrides command)</span>
    <input bind:value={raw} placeholder="set user Alice" />
  </label>
  <div class="row">
    <button class="btn" type="submit">Run insic</button>
  </div>
</form>
