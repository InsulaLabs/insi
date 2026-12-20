<script>
  import Chart from 'chart.js/auto';
  import { currentMetricLabel, metricLabel, metricSeries } from '../stats.js';

  let {
    metrics = [],
    metric = 'memory',
    mode = 'full',
    running = false,
    node = null
  } = $props();

  let canvas = $state(null);
  let chart = $state(null);

  const sparkline = $derived(mode === 'sparkline');
  const points = $derived(metrics || []);
  const empty = $derived(!running || points.length === 0);
  const emptyLabel = $derived(running ? 'Waiting for samples' : 'Stopped');
  const title = $derived(metric === 'cpu' ? 'CPU' : 'Memory');
  const current = $derived(node ? currentMetricLabel(node, metric) : '—');

  $effect(() => {
    if (!canvas || empty) return;

    const instance = new Chart(canvas, {
      type: 'line',
      data: {
        labels: [],
        datasets: [
          {
            label: metricLabel(metric),
            data: [],
            borderColor: '#111',
            backgroundColor: sparkline ? 'rgba(17, 17, 17, 0.06)' : 'transparent',
            fill: sparkline,
            borderWidth: sparkline ? 1.5 : 2,
            pointRadius: 0,
            pointHoverRadius: sparkline ? 0 : 3,
            tension: 0.25
          }
        ]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        interaction: { intersect: false, mode: 'index' },
        plugins: {
          legend: { display: false },
          tooltip: {
            enabled: !sparkline,
            callbacks: {
              label: (item) => {
                const value = Number(item.parsed.y || 0);
                return metric === 'cpu' ? `${value.toFixed(1)}%` : `${value.toFixed(1)} MB`;
              }
            }
          }
        },
        scales: {
          x: {
            display: !sparkline,
            ticks: { color: '#666', maxTicksLimit: 6, maxRotation: 0 },
            grid: { color: '#eee' }
          },
          y: {
            display: !sparkline,
            beginAtZero: true,
            ticks: {
              color: '#666',
              callback: (value) => (metric === 'cpu' ? `${value}%` : `${value}`)
            },
            grid: { color: '#eee' },
            title: {
              display: !sparkline,
              text: metricLabel(metric),
              color: '#5f5f5b'
            }
          }
        }
      }
    });

    chart = instance;
    return () => {
      instance.destroy();
      if (chart === instance) chart = null;
    };
  });

  $effect(() => {
    if (!chart || empty) return;
    chart.data.labels = points.map((p) => new Date(p.time).toLocaleTimeString());
    chart.data.datasets[0].data = metricSeries(points, metric);
    chart.data.datasets[0].label = metricLabel(metric);
    chart.update('none');
  });
</script>

<div class={sparkline ? 'chart-panel sparkline' : 'chart-panel'}>
  {#if !sparkline}
    <div class="chart-head">
      <span>{title}</span>
      <strong>{current}</strong>
    </div>
  {/if}
  {#if empty}
    <div class={sparkline ? 'chart-empty sparkline' : 'chart-empty'}>{emptyLabel}</div>
  {:else}
    <div class={sparkline ? 'chart-box sparkline' : 'chart-box fill'}>
      <canvas bind:this={canvas}></canvas>
    </div>
  {/if}
</div>
