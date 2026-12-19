<script>
  import { onMount } from 'svelte';
  import Chart from 'chart.js/auto';

  let { metrics = [], fill = false } = $props();
  let canvas = $state(null);
  let chart;

  onMount(() => {
    chart = new Chart(canvas, {
      type: 'line',
      data: {
        labels: [],
        datasets: [
          { label: 'Memory MB', data: [], borderColor: '#111', backgroundColor: 'transparent', tension: 0.25, yAxisID: 'y' },
          { label: 'CPU %', data: [], borderColor: '#8a8a84', backgroundColor: 'transparent', tension: 0.25, yAxisID: 'y1' }
        ]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { labels: { color: '#333' } } },
        scales: {
          x: { ticks: { color: '#666', maxTicksLimit: 6 }, grid: { color: '#eee' } },
          y: { ticks: { color: '#666' }, grid: { color: '#eee' } },
          y1: { position: 'right', ticks: { color: '#666' }, grid: { drawOnChartArea: false } }
        }
      }
    });
    return () => chart?.destroy();
  });

  $effect(() => {
    if (!chart) return;
    const points = metrics || [];
    chart.data.labels = points.map((p) => new Date(p.time).toLocaleTimeString());
    chart.data.datasets[0].data = points.map((p) => (p.rssBytes || 0) / (1024 * 1024));
    chart.data.datasets[1].data = points.map((p) => p.cpuPercent || 0);
    chart.update('none');
  });
</script>

<div class={fill ? 'chart-box fill' : 'chart-box'}>
  <canvas bind:this={canvas}></canvas>
</div>
