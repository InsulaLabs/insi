# API Key System

Insi authenticates requests with API keys. Entity keys isolate data, carry resource limits, and can mint aliases. Administrative create and delete operations require the system root key and the **private** binding.

## Key concepts

### Resource tracking and limits

Each entity tracks:

- **Bytes in memory** (`bytes_in_memory`): cache usage
- **Bytes on disk** (`bytes_on_disk`): value-store and blob usage
- **Events emitted** (`events_emitted`): published events in the current quota cycle
- **Subscribers** (`subscribers`): concurrent event subscriptions
- **Data RPS limit** (`rate_per_second_data_limit`): value, cache, and blob request rate
- **Event RPS limit** (`rate_per_second_event_limit`): publish and subscribe request rate

Internal trackers use prefixes such as `internal:api_key_memory_usage:<data_scope_uuid>`.

**Default limits for a newly created entity key:**

- Memory: 250 MB
- Disk: 1 GB
- Events: 1,000 per quota cycle
- Subscribers: 100
- Data RPS: 25
- Event RPS: 10

Rate-limit rejections return `429 Too Many Requests` with `Retry-After`. Storage and event quotas return `400 Bad Request` with usage headers.

### System root key

The cluster root key is derived from `instanceSecret`:

1. SHA-256 of the secret
2. Hex-encode the digest
3. Base64-encode that hex string

This key is not an `insi_` entity token. Admin routes compare the presented credential to this derived value.

## Key lifecycle (admin only)

Admin key routes are registered on the private binding.

### Create

- **Endpoint**: `POST /db/api/v1/admin/api/create`
- **Auth**: system root key

```json
{ "key_name": "myapp" }
```

Response:

```json
{ "key_name": "myapp", "key": "insi_..." }
```

The server generates a key UUID and data-scope UUID, initializes trackers and default limits, and returns the new entity root key.

### Delete and tombstones

- **Endpoint**: `POST /db/api/v1/admin/api/delete`
- **Auth**: system root key

```json
{ "key": "insi_..." }
```

Response:

```json
{ "success": "true" }
```

Deletion writes a tombstone at `internal:api_key_tombstone:<key_uuid>` whose value is the data-scope UUID. A leader-only runner wakes every 30 seconds and processes up to 1024 tombstones per cycle.

For each tombstone, the current runner:

1. Iterates keys with prefix `blob:<data_scope_uuid>:` (blob metadata), up to 1024 keys
2. Publishes `_:blob:deleted` for each blob metadata record and deletes that metadata
3. If blob metadata remains, continues on a later cycle
4. Deletes aliases mapped from the parent key
5. Removes key metadata and the tombstone

Value-store keys are stored as `<data_scope_uuid>:<user_key>`. The tombstone runner currently scans the `blob:` metadata prefix, not that value-store prefix. Operators should not assume value-store keys are removed by this cycle.

## Resource limit management

### Set limits (admin)

- **Endpoint**: `POST /db/api/v1/admin/limits/set`
- **Auth**: system root key
- **Binding**: private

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

Omitted limit fields stay unchanged. Success returns `{ "status": "ok" }`.

### View limits

- **Caller**: `GET /db/api/v1/limits` on the public binding, any valid key
- **Admin**: `POST /db/api/v1/admin/limits/get` on the private binding, system root key, body `{ "api_key": "insi_..." }`

Both return:

```json
{
  "usage": {
    "bytes_on_disk": 1048576,
    "bytes_in_memory": 262144,
    "events_emitted": 42,
    "subscribers": 3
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

`usage` does not include live RPS counters. RPS values appear only under `max_limits`.

## Aliases

Aliases are extra API keys that resolve to the same entity. They share data, permissions, and limits with the parent entity root key. Alias keys cannot create further aliases. The system root key cannot create aliases.

A single entity root key may have at most **16** aliases.

### Create an alias

- **Endpoint**: `GET /db/api/v1/alias/set`
- **Auth**: entity root key (not an alias, not the system root key)
- **Binding**: public

The response is:

```json
{ "alias": "insi_..." }
```

The server stores:

- `internal:alias_to_root:<alias_key>` → parent key UUID
- `internal:root_to_alias:<parent_key_uuid>:<alias_key>` → `"1"`

### Delete an alias

- **Endpoint**: `POST /db/api/v1/alias/delete`
- **Auth**: the parent entity root key
- **Body**: `{ "alias": "insi_..." }`

Alias keys cannot delete aliases. Success returns `{ "status": "ok" }`.

### List aliases

- **Endpoint**: `GET /db/api/v1/alias/list`
- **Auth**: any user key for that entity

```json
{ "aliases": ["insi_...", "insi_..."] }
```

## Terminology

**System root key**: Cluster administrative credential derived from `instanceSecret`.

**Entity root key**: Primary `insi_` key created through the admin API. This key can mint aliases.

**Alias key**: Subordinate `insi_` key that authenticates as the parent entity and can be revoked independently.
