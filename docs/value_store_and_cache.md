# Value Store and Cache

Insi provides two key-value stores: the **value store** (persistent disk storage) and the **cache** (in-memory storage). Both require a valid API key. Writes are reverse-proxied to the Raft leader. Reads can be served by any node.

## Overview

### Value store

- **Storage**: Persistent BadgerDB on disk
- **Durability**: Survives restarts
- **Resource accounting**: Counts against `bytes_on_disk`
- **Use cases**: Application state, configuration, durable records

### Cache

- **Storage**: In-memory BadgerDB
- **Durability**: Lost on restart or crash
- **Resource accounting**: Counts against `bytes_in_memory`
- **Use cases**: Sessions, temporary state, derived data

Cache mutations still go through the Raft log so every node applies the same in-memory updates.

## Authentication and routing

- Send the API key in `Authorization`. The server accepts a raw key or `Bearer <key>`.
- Value-store and cache routes are on the **public** binding.
- Write operations (`set`, `delete`, `setnx`, `cas`, `bump`, and the cache equivalents) are forwarded to the leader. The client receives the leader's response.

## Value store operations

### Get

`GET /db/api/v1/get?key=<key>`

Returns `404` if the key does not exist.

```json
{ "data": "value" }
```

### Set

`POST /db/api/v1/set`

```json
{ "key": "example_key", "value": "example_value" }
```

Success is `200` with an empty body.

### Set if not exists

`POST /db/api/v1/setnx`

Same body as set. Returns `409 Conflict` if the key already exists.

### Compare and swap

`POST /db/api/v1/cas`

```json
{
  "key": "example_key",
  "old_value": "expected_current_value",
  "new_value": "new_value"
}
```

- `412 Precondition Failed` if the key does not exist
- `409 Conflict` if the current value does not match `old_value`

### Delete

`POST /db/api/v1/delete`

```json
{ "key": "example_key" }
```

Deleting a missing key returns `200`.

### Iterate by prefix

`GET /db/api/v1/iterate/prefix?prefix=<prefix>&offset=<offset>&limit=<limit>`

`offset` and `limit` are required query parameters and must parse as integers. A non-positive `limit` becomes `100`. There is no 1000 cap on this endpoint.

A trailing `*` on `prefix` is stripped. An empty result returns `404`.

```json
{ "data": ["key1", "key2", "key3"] }
```

### Bump

`POST /db/api/v1/bump`

```json
{ "key": "counter_key", "value": "5" }
```

`value` is a signed integer delta encoded as a string.

- Missing keys are treated as `"0"`
- Existing values must be integer strings
- Negative results are floored at `"0"`

Examples:

- `"10"` bumped by `"-3"` becomes `"7"`
- `"5"` bumped by `"-10"` becomes `"0"`

## Cache operations

Cache routes mirror the value store, with these path and response differences:

| Operation | Method and path |
|-----------|-----------------|
| Set | `POST /db/api/v1/cache/set` |
| Get | `GET /db/api/v1/cache/get?key=<key>` |
| Delete | `POST /db/api/v1/cache/delete` |
| SetNX | `POST /db/api/v1/cache/setnx` |
| CAS | `POST /db/api/v1/cache/cas` |
| Iterate | `GET /db/api/v1/cache/iterate/prefix?prefix=&offset=&limit=` |

Cache get returns `{ "data": "value" }`. Cache delete accepts `{ "key": "..." }`.

Cache iterate treats missing or invalid `offset`/`limit` as `0` and `100`. `limit` is capped at `1000`. The response is a raw JSON array of strings, not a `{ "data": ... }` object:

```json
["key1", "key2", "key3"]
```

Cache CAS returns `412` if the key is missing or if the FSM swap fails, and `409` if the current value does not match `old_value`.

## Resource management

- Value store operations count against `bytes_on_disk`
- Cache operations count against `bytes_in_memory`
- Usage is `len(key) + len(value)` for the stored pair; updates apply the size delta

When a storage limit is exceeded, the API returns `400 Bad Request` with:

- `X-Current-Disk-Usage` and `X-Disk-Usage-Limit`, or
- `X-Current-Memory-Usage` and `X-Memory-Usage-Limit`

## Data scoping

User keys are stored as `<data_scope_uuid>:<user_key>`. Iterate responses strip that prefix so clients see the original key names. When an API key is deleted, tombstone cleanup deletes the value-store keys under `<data_scope_uuid>:`. See [api_keys.md](api_keys.md).

## Size limits

Keys and values must not exceed `MaxValueSize` (1 MiB). Oversized requests return `400` with `Key is too large` or `Value is too large`.

## Error handling

- **401 Unauthorized**: Missing or invalid API key
- **400 Bad Request**: Invalid payload, missing parameters, size limits, or quota limits
- **404 Not Found**: Key missing on get, or no keys for a value-store prefix iterate
- **409 Conflict**: SetNX key exists, or CAS value changed
- **412 Precondition Failed**: CAS target key does not exist
- **429 Too Many Requests**: IP or per-key rate limit exceeded
- **500 Internal Server Error**: Server-side failure
- **502 Bad Gateway**: Follower could not forward the write to the leader
- **503 Service Unavailable**: Leader address could not be resolved
