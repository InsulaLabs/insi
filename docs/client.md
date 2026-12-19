# Insi HTTP API Specification

This document describes the HTTP API used by the official Go client (`github.com/InsulaLabs/insi/client`). Use it to build another client or to inspect request and response shapes.

## General concepts

### Authentication

Send the API key in `Authorization`:

```
Authorization: your-api-key
```

The server also accepts `Authorization: Bearer your-api-key`. The Go client sends the raw key.

Administrative, join, internal, and process-extension endpoints require the system root key.

### Bindings

- **Public**: data, cache, blobs, events, ping, caller limits, aliases
- **Private**: `db/api/v1/join`, `db/api/v1/admin/*`, `db/api/v1/extension/*`, and `db/internal/v1/*`

The Go client chooses the private base URL for join, admin, and extension paths.

### Content type

JSON POST bodies use `Content-Type: application/json`. Blob uploads use `multipart/form-data`.

### JSON field names

Request and response fields use snake_case, for example `key_name`, `old_value`, `api_key`, and `root_api_key`.

### Leader forwarding

Ordinary writes that reach a follower are reverse-proxied to the leader. The client receives the leader's status and body.

Event subscribe is accepted by the contacted node. If a write-forwarding path ever returns `307` or `308`, the Go client follows the redirect. If `EnableLeaderStickiness` is true, those statuses update the client's preferred node.

### Errors

- **400**: Malformed request or quota exceeded. Quota responses include:
  - `X-Current-Disk-Usage`, `X-Disk-Usage-Limit`
  - `X-Current-Memory-Usage`, `X-Memory-Usage-Limit`
  - `X-Current-Events`, `X-Events-Limit`
- **401**: Invalid or missing API key. Some handlers return `{ "error_type": "...", "message": "..." }`.
- **404**: Missing key or blob, or no keys for some iterate operations
- **409** / **412**: Failed SetNX or CAS
- **429**: Rate limited. Headers include `Retry-After`. IP limits also include `X-RateLimit-Limit` and `X-RateLimit-Burst`.
- **502**: Follower could not proxy to the leader
- **503**: Leader unavailable, or subscriber limit exceeded

## Value store

### Get

- `GET /db/api/v1/get?key=`
- Success: `{ "data": "value" }`
- Missing key: `404`

### Set

- `POST /db/api/v1/set`
- Body: `{ "key": "string", "value": "string" }`

### SetNX

- `POST /db/api/v1/setnx`
- Body: `{ "key": "string", "value": "string" }`
- Existing key: `409`

### Compare and swap

- `POST /db/api/v1/cas`
- Body: `{ "key": "string", "old_value": "string", "new_value": "string" }`
- Missing key: `412`
- Value changed: `409`

### Bump

- `POST /db/api/v1/bump`
- Body: `{ "key": "string", "value": "integer-as-string" }`
- Missing keys start at `0`. Negative results floor at `0`.

### Delete

- `POST /db/api/v1/delete`
- Body: `{ "key": "string" }`
- Missing keys still return success

### Iterate by prefix

- `GET /db/api/v1/iterate/prefix?prefix=&offset=&limit=`
- `offset` and `limit` must be present and numeric
- Success: `{ "data": ["key1", "key2"] }`
- No matches: `404`

## Cache

Cache operations use the same payloads as the value store.

- `POST /db/api/v1/cache/set`
- `GET /db/api/v1/cache/get?key=`
- `POST /db/api/v1/cache/delete`
- `POST /db/api/v1/cache/setnx`
- `POST /db/api/v1/cache/cas`
- `GET /db/api/v1/cache/iterate/prefix?prefix=&offset=&limit=`

Cache iterate returns a raw JSON array of strings. Missing offset or limit default to `0` and `100`. Limit is capped at `1000`.

## Blobs

### Upload

- `POST /db/api/v1/blob/set`
- `multipart/form-data` with `key` and file field `blob`
- Existing blob: `400` and `X-Blob-Already-Exists`
- Active tombstone: `400`, `X-Blob-Tombstone-Exists`, `X-Time-Until-Next-Tombstone-Cycle`

### Download

- `GET /db/api/v1/blob/get?key=`
- Success: raw bytes
- Missing or tombstoned: `404`

### Delete

- `POST /db/api/v1/blob/delete`
- Body: `{ "key": "string" }`
- Success: `202 Accepted`

### Iterate

- `GET /db/api/v1/blob/iterate/prefix?prefix=&offset=&limit=`
- Success: `{ "data": ["key1"] }`

## Events

### Publish

- `POST /db/api/v1/events`
- Body: `{ "topic": "string", "data": {} }`
- Quota exceeded: `400` with `X-Current-Events` and `X-Events-Limit`

### Subscribe

- WebSocket `GET /db/api/v1/events/subscribe?topic=`
- Send the API key in `Authorization`
- Messages: `{ "topic": "...", "data": ..., "emitted_at": "..." }`
- Subscriber limit: `503`

### Purge

- `POST` or `DELETE /db/api/v1/events/purge`
- Disconnects this key's subscribers on the contacted node
- Response: `{ "success": true, "key_uuid": "...", "disconnected_sessions": 0 }`

### Shake

- `POST` or `DELETE /db/api/v1/events/shake`
- Cluster-wide disconnect and subscriber-count reset
- Response: `{ "success": true, "disconnected_sessions": 0 }`

## Aliases

### Create

- `GET /db/api/v1/alias/set`
- Entity root key only
- Response: `{ "alias": "insi_..." }`

### Delete

- `POST /db/api/v1/alias/delete`
- Body: `{ "alias": "string" }`
- Must authenticate with the parent entity root key

### List

- `GET /db/api/v1/alias/list`
- Response: `{ "aliases": ["insi_..."] }`

## System and admin

Admin and join routes use the private binding and the root key.

### Join

- `GET /db/api/v1/join?followerId=&followerAddr=`

### Ping

- `GET /db/api/v1/ping` (public)
- Response:

```json
{
  "status": "ok",
  "entity": "myapp",
  "node-badge-id": "...",
  "leader": "node0",
  "uptime": "2h34m12s"
}
```

### Create API key

- `POST /db/api/v1/admin/api/create`
- Body: `{ "key_name": "string" }`
- Response: `{ "key": "insi_...", "key_name": "string" }`

### Delete API key

- `POST /db/api/v1/admin/api/delete`
- Body: `{ "key": "insi_..." }`
- Response: `{ "success": "true" }`

### Caller limits

- `GET /db/api/v1/limits` (public)

```json
{
  "usage": {
    "bytes_on_disk": 1048576,
    "bytes_in_memory": 262144,
    "events_emitted": 150,
    "subscribers": 5
  },
  "max_limits": {
    "bytes_on_disk": 1073741824,
    "bytes_in_memory": 262144000,
    "events_emitted": 1000,
    "subscribers": 100,
    "rate_per_second_data_limit": 25,
    "rate_per_second_event_limit": 10
  }
}
```

### Set limits

- `POST /db/api/v1/admin/limits/set`
- Body: `{ "api_key": "string", "limits": { ... } }`

### Limits for a key

- `POST /db/api/v1/admin/limits/get`
- Body: `{ "api_key": "string" }`
- Response matches caller limits

### Operations per second

- `GET /db/api/v1/admin/metrics/ops`

```json
{
  "op_vs": 12.34,
  "op_cache": 5.67,
  "op_events": 8.90,
  "op_subscribers": 1.23,
  "op_blobs": 4.56,
  "op_system": 7.89
}
```

### Insight

- `POST /db/api/v1/admin/insight/entity` body `{ "root_api_key": "string" }` → `{ "entity": { ... } }`
- `POST /db/api/v1/admin/insight/entities` body `{ "offset": 0, "limit": 100 }` → `{ "entities": [ ... ] }`
- `POST /db/api/v1/admin/insight/entity_by_alias` body `{ "alias": "string" }` → `{ "entity": { ... } }`

Each entity object contains `root_api_key`, `aliases`, `data_scope_uuid`, `key_uuid`, and `usage` (a limits response with nested `usage` and `max_limits`).

## Process extension

Process routes are private and documented in [process_extension.md](process_extension.md):

- `GET /db/api/v1/extension/process/list`
- `POST /db/api/v1/extension/process/register`
- `POST /db/api/v1/extension/process/start`
- `POST /db/api/v1/extension/process/stop`
- `POST /db/api/v1/extension/process/restart`
- `POST /db/api/v1/extension/process/status`
