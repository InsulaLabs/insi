# Rate Limiting and Security

Insi applies IP allowlists, IP-based rate limits, per-key rate limits, and resource quotas. Configuration keys are camelCase. See [configuration.md](configuration.md).

## Request path

1. Resolve the client IP, honoring `X-Forwarded-For` only when the direct peer is a trusted proxy
2. Enforce `permittedIPs`
3. Apply the IP rate limiter for the route category
4. Authenticate the API key
5. Apply the per-key data or event RPS limit
6. Apply storage or event quotas where relevant

## IP allowlist

```yaml
permittedIPs:
  - "127.0.0.1"
  - "::1"
  - "*"
trustedProxies:
  - "127.0.0.1"
  - "::1"
```

- Matching is exact IP string equality. CIDR notation is not supported.
- `"*"` allows any IP on **public** routes only. Private routes ignore `"*"`.
- An empty `permittedIPs` list denies all requests.
- Blocked requests return `403 Forbidden`.

When the connecting address is in `trustedProxies`, Insi uses the first `X-Forwarded-For` hop as the client IP.

## IP rate limits

Each public category has a token-bucket limiter:

```yaml
rateLimiters:
  values:
    limit: 1000
    burst: 1500
  cache:
    limit: 1000
    burst: 1500
  events:
    limit: 1000
    burst: 1500
  system:
    limit: 10
    burst: 15
  default:
    limit: 5
    burst: 10
```

Categories:

- **values**: value store and blob routes
- **cache**: cache routes
- **events**: publish, subscribe, purge, shake
- **system**: ping, limits, aliases
- **default**: fallback

The system root key and requests already forwarded with `X-Cluster-Internal-Forward: true` skip the IP limiter.

When the IP limiter rejects a request:

```http
HTTP/1.1 429 Too Many Requests
Retry-After: 1
X-RateLimit-Limit: 1000
X-RateLimit-Burst: 1500
```

## Per-key rate limits

Each entity has independent data and event rates:

- Data default: 25 requests per second (`set`, `get`, cache, blobs, and similar)
- Event default: 10 requests per second (publish, subscribe, purge, shake)

These limits are stored per entity and can be changed with the admin limits API. A per-key rejection returns `429` and `Retry-After`. It does not add `X-RateLimit-Limit` or `X-RateLimit-Burst`.

## Resource quotas

Quotas return `400 Bad Request`, not `429`.

| Quota | Default | Headers |
|-------|---------|---------|
| Disk | 1 GB | `X-Current-Disk-Usage`, `X-Disk-Usage-Limit` |
| Memory | 250 MB | `X-Current-Memory-Usage`, `X-Memory-Usage-Limit` |
| Events | 1,000 per cycle | `X-Current-Events`, `X-Events-Limit` |
| Subscribers | 100 | subscribe returns `503` |

Event quota reset starts when the limit is first hit. Further publishes are rejected for 24 hours, then the counter resets. The error text is `Daily event limit reached. Please try again tomorrow.` or `Daily event limit exceeded. Please try again tomorrow.`

## Public and private bindings

**Public** (`publicBinding`): value store, cache, blobs, events, ping, caller limits, aliases.

**Private** (`privateBinding`): join, `/db/api/v1/admin/*`, `/db/internal/v1/*`, and `/db/api/v1/extension/process/*`.

Admin and internal routes require the system root key. Process routes also require the root key.

## API keys

Entity keys look like `insi_<base64>`. The payload is AES-256-GCM encrypted with a key derived from SHA-256 of `instanceSecret`.

The encrypted token JSON uses compact field names:

```json
{
  "ds": "data-scope-uuid",
  "k": "key-uuid",
  "is_alias": false
}
```

The entity name is stored in cluster state, not in the issued token string.

Validation:

1. Accept a raw key or strip a `Bearer ` prefix
2. If the credential equals the derived root key, treat it as root
3. Otherwise require the `insi_` prefix, decrypt, and load the key from the FSM
4. Reject tombstoned or unknown keys
5. Cache successful lookups for `cache.keys`, without extending TTL on hit

The sample `cluster.yaml` sets `cache.keys: 1m`. `insid --new-cfg` generates `1h`.

## Tombstones

API key deletion writes `internal:api_key_tombstone:<key_uuid>`. The leader runner executes every 30 seconds and processes up to 1024 tombstones. Current cleanup iterates blob metadata under `blob:<data_scope_uuid>:`, then aliases and key metadata. See [api_keys.md](api_keys.md).

Blob deletion writes `_:blob:tombstone:` plus the blob metadata key and is collected on a 30-second cycle.

## Limits API

`GET /db/api/v1/limits`:

```json
{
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
```

Administrators change limits with `POST /db/api/v1/admin/limits/set` on the private binding.

## Operational guidance

- Use TLS in production (`serverMustUseTLS: true` and a real certificate)
- Keep private bindings off the public internet
- Put exact admin IPs in `permittedIPs`; do not rely on `"*"` for private routes
- Rotate entity keys by creating a new key and deleting the old one
- Honor `Retry-After` on `429` responses
- Treat `instanceSecret` as the root credential; rotating it invalidates the derived root key and existing encrypted entity tokens
