<script>
  let { items = [], value = '', onChange } = $props();
</script>

<nav class="subnav" aria-label="Section">
  {#each items as item}
    <button
      type="button"
      class={value === item.id ? 'active' : ''}
      onclick={() => onChange(item.id)}
    >{item.label}</button>
  {/each}
</nav>
