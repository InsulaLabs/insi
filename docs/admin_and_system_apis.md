# Admin and System APIs

Administrative APIs require the system root key and the **private** binding. In the sample cluster, node0's private address is `https://localhost:8446`.

User-facing system routes such as ping and caller limits stay on the public binding.

## Authentication

- Admin routes: system root key derived from `instanceSecret`
- Public system routes: any valid entity key or the root key
- `Authorization` may be the raw key or `Bearer <key>`

If a follower receives a write or admin mutation, it reverse-proxies the request to the leader and returns the leader's response.

## Entity insights

### Get one entity

`POST /db/api/v1/admin/insight/entity`

```json
{ "root_api_key": "insi_..." }
```

```json
{
  "entity": {
    "root_api_key": "insi_...",
    "aliases": ["insi_..."],
    "data_scope_uuid": "...",
    "key_uuid": "...",
    "usage": {
      "usage": {
        "bytes_in_memory": 1048576,
        "bytes_on_disk": 5242880,
        "events_emitted": 42,
        "subscribers": 3
      },
      "max_limits": {
        "bytes_in_memory": 262144000,
        "bytes_on_disk": 1073741824,
        "events_emitted": 1000,
        "subscribers": 100,
        "rate_per_second_data_limit": 25,
        "rate_per_second_event_limit": 10
      }
    }
  }
}
```

### List entities

`POST /db/api/v1/admin/insight/entities`

```json
{ "offset": 0, "limit": 50 }
```

```json
{ "entities": [ { "root_api_key": "...", "aliases": [], "data_scope_uuid": "...", "key_uuid": "...", "usage": { } } ] }
```

### Get entity by alias

`POST /db/api/v1/admin/insight/entity_by_alias`

```json
{ "alias": "insi_..." }
```

The response shape matches the single-entity endpoint.

## API keys

### Create

`POST /db/api/v1/admin/api/create`

```json
{ "key_name": "myapp" }
```

```json
{ "key_name": "myapp", "key": "insi_..." }
```

### Delete

`POST /db/api/v1/admin/api/delete`

```json
{ "key": "insi_..." }
```

```json
{ "success": "true" }
```

Deletion is tombstoned. See [api_keys.md](api_keys.md).

## Limits

### Set limits

`POST /db/api/v1/admin/limits/set`

```json
{
  "api_key": "insi_...",
  "limits": {
    "bytes_in_memory": 500000000,
    "bytes_on_disk": 2147483648,
    "events_emitted": 2000,
    "subscribers": 200,
    "rate_per_second_data_limit": 50,
    "rate_per_second_event_limit": 20
  }
}
```

Omitted fields stay unchanged. Success returns `{ "status": "ok" }`.

### Get limits for a key

`POST /db/api/v1/admin/limits/get`

```json
{ "api_key": "insi_..." }
```

The response matches `GET /db/api/v1/limits`: `{ "usage": ..., "max_limits": ... }`. A missing key returns `404` with `API_KEY_NOT_FOUND`.

### Get caller limits

`GET /db/api/v1/limits` is public and uses the caller's key.

## Metrics

`GET /db/api/v1/admin/metrics/ops`

```json
{
  "op_vs": 45.67,
  "op_cache": 23.12,
  "op_events": 8.90,
  "op_subscribers": 2.34,
  "op_blobs": 12.45,
  "op_system": 5.67
}
```

## Cluster join

`GET /db/api/v1/join?followerId=<nodeId>&followerAddr=<raftAddr>`

Private binding, system root key, leader only. Followers auto-join on first launch; this endpoint is for manual join and recovery.

## Ping

`GET /db/api/v1/ping` is public and accepts any valid key.

```json
{
  "status": "ok",
  "entity": "myapp",
  "node-badge-id": "...",
  "leader": "node0",
  "uptime": "2h34m12s"
}
```

Failed authentication returns `401` with `{ "error_type": "AUTHENTICATION_FAILED", "message": "..." }`.

## Default entity limits

- Memory: 250 MB
- Disk: 1 GB
- Events: 1,000 per quota cycle
- Subscribers: 100
- Data RPS: 25
- Event RPS: 10

## Error responses

- **401 Unauthorized**: Missing or invalid root key on admin routes
- **403 Forbidden**: Client IP is not in `permittedIPs`
- **404 Not Found**: Entity or key not found
- **429 Too Many Requests**: Rate limit exceeded
- **500 Internal Server Error**: Server failure
- **502 Bad Gateway**: Follower could not proxy to the leader
- **503 Service Unavailable**: Leader could not be resolved

## CLI

```bash
insic --root api add myapp
insic --root api delete "$KEY"
insic --root api limits "$KEY"
insic --root api set-limits "$KEY" --disk 2147483648 --mem 500000000 --events 2000 --subs 200 --rps-data 50 --rps-event 20
insic --root admin ops
insic --root admin insight entity "$KEY"
insic --root admin insight entities 0 50
insic --root admin insight entity-by-alias "$ALIAS"
insic ping
```
