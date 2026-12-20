<script>
  let { open = false, title = 'Confirm', body = '', confirmLabel = 'Confirm', onConfirm, onCancel } = $props();
</script>

{#if open}
  <div class="overlay" role="presentation" onclick={onCancel} onkeydown={(e) => { if (e.key === 'Escape') onCancel?.(); }}></div>
  <div class="card" style="position:fixed;left:50%;top:30%;transform:translateX(-50%);z-index:16;width:min(420px,90%);">
    <h2 style="margin-top:0">{title}</h2>
    <p class="muted">{body}</p>
    <div class="row">
      <button class="btn" type="button" onclick={onConfirm}>{confirmLabel}</button>
      <button class="btn secondary" type="button" onclick={onCancel}>Cancel</button>
    </div>
  </div>
{/if}
