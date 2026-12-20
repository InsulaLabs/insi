import { formatBytes } from './api.js';

export function isRunning(node) {
  return Boolean(node?.process?.running);
}

export function liveMemory(node) {
  if (!isRunning(node)) return '—';
  return formatBytes(node.process?.rssBytes);
}

export function liveCpu(node) {
  if (!isRunning(node)) return '—';
  return `${Number(node.process?.cpuPercent || 0).toFixed(1)}%`;
}

export function livePid(node) {
  if (!isRunning(node) || !node.process?.pid) return '—';
  return String(node.process.pid);
}

export function lastSampleTime(node) {
  const metrics = node?.process?.metrics || [];
  const last = metrics[metrics.length - 1];
  if (!last?.time) return '—';
  return new Date(last.time).toLocaleTimeString();
}

export function metricSeries(metrics, metric) {
  return (metrics || []).map((point) => {
    if (metric === 'cpu') return Number(point.cpuPercent || 0);
    return (point.rssBytes || 0) / (1024 * 1024);
  });
}

export function metricLabel(metric) {
  return metric === 'cpu' ? 'CPU %' : 'Memory MB';
}

export function currentMetricLabel(node, metric) {
  if (metric === 'cpu') return liveCpu(node);
  return liveMemory(node);
}
