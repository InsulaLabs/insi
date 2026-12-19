async function request(path, options = {}) {
  const res = await fetch(path, options);
  const text = await res.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { error: text };
  }
  if (!res.ok) {
    throw new Error(data?.error || res.statusText);
  }
  return data;
}

export const api = {
  status: () => request('/api/status'),
  cluster: () => request('/api/cluster'),
  loadPath: (path) => request('/api/cluster/path', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ path })
  }),
  upload: (file) => {
    const body = new FormData();
    body.append('file', file);
    return request('/api/cluster/upload', { method: 'POST', body });
  },
  unload: () => request('/api/cluster/unload', { method: 'POST' }),
  nodes: () => request('/api/nodes'),
  startNode: (id) => request(`/api/nodes/${id}/start`, { method: 'POST' }),
  stopNode: (id) => request(`/api/nodes/${id}/stop`, { method: 'POST' }),
  startAll: () => request('/api/nodes/start-all', { method: 'POST' }),
  stopAll: () => request('/api/nodes/stop-all', { method: 'POST' }),
  hostAll: () => request('/api/nodes/host', { method: 'POST' }),
  node: (id) => request(`/api/nodes/${id}`),
  nodeLogs: (id) => request(`/api/nodes/${id}/logs`),
  pingNode: (id) => request(`/api/nodes/${id}/ping`, { method: 'POST' }),
  keys: () => request('/api/keys'),
  createKey: (name, target) => request('/api/keys', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name, target })
  }),
  revealKey: (name) => request(`/api/keys/${encodeURIComponent(name)}/reveal`),
  verifyKey: (name) => request(`/api/keys/${encodeURIComponent(name)}/verify`, { method: 'POST' }),
  keyLimits: (name) => request(`/api/keys/${encodeURIComponent(name)}/limits`),
  setLimits: (name, limits) => request(`/api/keys/${encodeURIComponent(name)}/limits`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(limits)
  }),
  deleteKey: (name) => request(`/api/keys/${encodeURIComponent(name)}`, { method: 'DELETE' }),
  run: (payload) => request('/api/console/run', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload)
  }),
  subscribe: (payload) => request('/api/console/subscribe', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload)
  }),
  stopSubscribe: (name) => request(`/api/console/subscribe/${name}`, { method: 'POST' }),
  processes: () => request('/api/processes')
};

export function formatBytes(n) {
  if (!n) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB'];
  let i = 0;
  let v = n;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i += 1;
  }
  return `${v.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}
