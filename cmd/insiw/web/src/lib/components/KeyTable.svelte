<script>
  let { keys = [], onReveal, onVerify, onLimits, onDelete } = $props();
</script>

<div class="table-wrap">
  <table class="table">
    <thead>
      <tr>
        <th>Name</th>
        <th>Key</th>
        <th>Created</th>
        <th></th>
      </tr>
    </thead>
    <tbody>
      {#each keys as key}
        <tr>
          <td>{key.name}</td>
          <td class="mono">{key.masked}</td>
          <td class="muted">{key.createdAt ? new Date(key.createdAt).toLocaleString() : '—'}</td>
          <td>
            <div class="row">
              <button class="btn ghost" type="button" onclick={() => onReveal(key.name)}>Reveal</button>
              <button class="btn ghost" type="button" onclick={() => onVerify(key.name)}>Verify</button>
              <button class="btn ghost" type="button" onclick={() => onLimits(key.name)}>Limits</button>
              <button class="btn danger" type="button" onclick={() => onDelete(key.name)}>Delete</button>
            </div>
          </td>
        </tr>
      {:else}
        <tr><td colspan="4" class="muted">No keys stored yet.</td></tr>
      {/each}
    </tbody>
  </table>
</div>
