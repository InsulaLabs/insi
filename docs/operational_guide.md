# Operational Guide

This guide covers cluster operation, internal endpoints, storage layout, backup, and routine troubleshooting.

## Starting nodes

```bash
# All nodes in the local config
insid --host --config cluster.yaml

# One node
insid --as node0 --config cluster.yaml

# Generate a starter config
insid --new-cfg ./cluster.yaml
```

`--host` and `--as` are mutually exclusive. One of them is required unless `--new-cfg` is used.

## Internal APIs

Internal routes are on the private binding and require the system root key.

### Blob download

`GET /db/internal/v1/blob/download?key=<key>&scope=<data_scope_uuid>`

Followers use this endpoint to replicate blob bytes after `_:blob:uploaded`.

### Subscription slots

`POST /db/internal/v1/subscriptions/request_slot`

```json
{ "data_scope_uuid": "..." }
```

`POST /db/internal/v1/subscriptions/release_slot`

Same body. Followers use these endpoints so the leader can enforce per-entity subscriber limits.

## Value store operations used in production

These public routes are the live API. See [value_store_and_cache.md](value_store_and_cache.md).

- `POST /db/api/v1/cas` — `412` if the key is missing, `409` if the value changed
- `POST /db/api/v1/setnx` — `409` if the key exists
- `POST /db/api/v1/bump` — integer delta; result floored at `0`
- `POST /db/api/v1/cache/cas` and `POST /db/api/v1/cache/setnx` for cache

## Health and metrics

### Ping

`GET /db/api/v1/ping` on the public binding:

```json
{
  "status": "ok",
  "entity": "myapp",
  "node-badge-id": "...",
  "leader": "node0",
  "uptime": "2h34m12s"
}
```

### Operations per second

`GET /db/api/v1/admin/metrics/ops` on the private binding, root key. Fields are `op_vs`, `op_cache`, `op_events`, `op_subscribers`, `op_blobs`, and `op_system`.

### Caller limits

`GET /db/api/v1/limits` returns `{ "usage": ..., "max_limits": ... }`.

## Logs

Useful log signals:

- `Token validation failed during ping`
- `Rate limit exceeded`
- Auto-join success or failure
- FSM apply errors
- Blob hash mismatches and replication retries

## Data directories

For each node, under `insiHome`:

| Path | Contents |
|------|----------|
| `keys/` | TLS cert and key |
| `{nodeId}.lock` | First-launch lock |
| `{nodeId}/raft_data/` | Raft log, `bolt.db`, snapshots |
| `{nodeId}/{nodeId}/values/` | Persistent value store |
| `{nodeId}/blobs/` | Blob files |
| `{nodeId}/{nodeId}.identity.encrypted` | Node identity |
| `{nodeId}/extensions/process/` | Process manager state |

Cache data lives in memory only.

## Backup

Stop writers or snapshot a follower, then copy the node directory and blob files. A practical full backup:

```bash
# After a clean shutdown
tar -czf backup-node0-$(date +%Y%m%d).tar.gz \
  /var/lib/insi/node0 \
  /var/lib/insi/cluster.yaml
```

Include every node's `{insiHome}/{nodeId}` tree if you need blob files from each replica. Cache contents do not need backup.

Restore onto the same `insiHome` layout, start the leader first, then start followers so they can rejoin.

## Rate limiter configuration

```yaml
rateLimiters:
  values:
    limit: 1000
    burst: 1500
  cache:
    limit: 1000
    burst: 1500
  events:
    limit: 500
    burst: 750
  system:
    limit: 25
    burst: 50
  default:
    limit: 50
    burst: 100
```

```yaml
cache:
  standard-ttl: 60m
  keys: 1m

sessions:
  eventChannelSize: 256
  webSocketReadBufferSize: 1024
  webSocketWriteBufferSize: 1024
  maxConnections: 1000
```

`cache.keys` is the API-key lookup TTL. `cache.standard-ttl` is required by config validation.

## Incident response

### Compromised entity key

```bash
curl -k -X POST https://localhost:8446/db/api/v1/admin/api/delete \
  -H "Authorization: Bearer $ROOT_KEY" \
  -H "Content-Type: application/json" \
  -d '{"key":"insi_compromised_key"}'
```

If only an alias leaked, delete the alias with the entity root key and leave the parent key in place.

### Compromised instance secret

Rotating `instanceSecret` changes the derived root key and the encryption key for `insi_` tokens. Existing entity keys will fail decryption until they are reissued. Update every node, restart the cluster, and create replacement entity keys.

## Troubleshooting

**Authentication failures**

- Confirm the client sends the entity key or the derived root key
- Confirm every node uses the same `instanceSecret`
- A deleted key remains unusable after the tombstone is written

**Rate limits**

```bash
curl -k -H "Authorization: Bearer $API_KEY" \
  https://localhost:8443/db/api/v1/limits
```

**TLS errors**

The sample cluster uses HTTPS. curl needs `-k` with the generated self-signed certificate. Set `INSI_SKIP_VERIFY=true` for `insic` direct mode, or `clientSkipVerify: true` when using a config file.

**Private route 403**

Add the client IP to `permittedIPs`. `"*"` does not authorize private routes.
