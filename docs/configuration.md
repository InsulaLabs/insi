# Configuration

`insid` loads a YAML cluster file. Keys are camelCase, except `cache.standard-ttl`. Underscore-separated keys are ignored and fail validation.

The repository sample is [cluster.yaml](../cluster.yaml). Generate a starter file with:

```bash
insid --new-cfg ./cluster.yaml
```

## Top-level fields

| YAML key | Required | Meaning |
|----------|----------|---------|
| `instanceSecret` | yes | Shared cluster secret. Used to derive the root API key and encrypt entity tokens. |
| `rootPrefix` | yes | Prefix for root-scoped FSM keys |
| `defaultLeader` | yes if nodes exist | Node ID other members contact on first join |
| `nodes` | yes | Map of node ID to node config |
| `insiHome` | yes | Data directory for keys, Raft, values, and blobs |
| `tls.cert` / `tls.key` | both or neither | Certificate paths. Required when `serverMustUseTLS` is true. |
| `serverMustUseTLS` | no | If true, cert and key must be set |
| `clientSkipVerify` | no | Skip TLS verification for join and local clients |
| `trustedProxies` | no | Exact IPs allowed to supply `X-Forwarded-For` |
| `permittedIPs` | no | Exact client IPs. Empty denies all. `"*"` is public-only. |
| `cache.standard-ttl` | yes, non-zero | Required duration. Sample value `60m`. |
| `cache.keys` | yes, non-zero | API-key lookup cache TTL |
| `rateLimiters` | yes | Per-category `limit` and `burst` |
| `sessions` | yes | Event and WebSocket sizes; all values must be `> 0` |
| `logging.level` | no | `debug`, `info`, `warn`, or `error`. Unknown values fall back to info. |

## Node fields

| YAML key | Required | Meaning |
|----------|----------|---------|
| `raftBinding` | yes | Raft listen address |
| `privateBinding` | yes | Admin, join, internal, and process listen address |
| `publicBinding` | yes | Client API listen address |
| `nodeSecret` | yes, unique | Node identity secret |
| `clientDomain` | no | Hostname used when building leader URLs |

## Rate limiters

```yaml
rateLimiters:
  values:
    limit: 1000
    burst: 1500
  cache:
    limit: 1000
    burst: 1500
  system:
    limit: 10
    burst: 15
  events:
    limit: 1000
    burst: 1500
  default:
    limit: 5
    burst: 10
```

Each category must have a non-zero `limit`. `limit` is requests per second. `burst` is the token-bucket burst size.

## Sessions

```yaml
sessions:
  eventChannelSize: 256
  webSocketReadBufferSize: 1024
  webSocketWriteBufferSize: 1024
  maxConnections: 1000
```

## Sample cluster

The checked-in sample binds a three-node local cluster:

| Node | Public | Private | Raft |
|------|--------|---------|------|
| node0 | `127.0.0.1:8443` | `127.0.0.1:8446` | `127.0.0.1:2222` |
| node1 | `127.0.0.1:8444` | `127.0.0.1:8447` | `127.0.0.1:2223` |
| node2 | `127.0.0.1:8445` | `127.0.0.1:8448` | `127.0.0.1:2224` |

It sets `serverMustUseTLS: true`, `clientSkipVerify: true`, and `insiHome` under the developer home directory. Update those paths before using the file on another machine.

## Generated defaults

`insid --new-cfg` writes a three-node localhost config with:

- `insiHome: data/insi`
- `serverMustUseTLS: true`
- placeholder TLS paths `keys/server.crt` and `keys/server.key`
- `trustedProxies`: `127.0.0.1`, `::1`
- empty `permittedIPs` (deny all until you add addresses)
- `cache.standard-ttl: 5m`, `cache.keys: 1h`
- generated ports in the `7000`/`8080` range

Replace the placeholder secrets, TLS paths, and IP list before starting the server.

## TLS behavior

- If cert and key are set, public and private listeners use HTTPS
- If they are omitted and `serverMustUseTLS` is false, the server logs that it is starting insecure HTTP
- The Go client and `insic` always dial `https://`
- If `{insiHome}/keys` does not exist, runtime creates a self-signed certificate there

## Root API key

```
root = base64( hex( sha256(instanceSecret) ) )
```

`insic --root` and `insid` both use this derivation.

## Data directory layout

Under `insiHome`:

```
keys/server.crt
keys/server.key
{nodeId}.lock
{nodeId}/{nodeId}.identity.encrypted
{nodeId}/raft_data/bolt.db
{nodeId}/raft_data/snapshots/
{nodeId}/{nodeId}/values/          # persistent Badger
{nodeId}/blobs/{dataScope}/{sha256(key)}
{nodeId}/extensions/process/processes.json
```

Cache data is in-memory and is not written under `insiHome`.

## IP filtering notes

- `permittedIPs` entries are exact IP strings, not CIDR ranges
- `"*"` allows any client on public routes and is ignored on private routes
- Private admin traffic needs the operator IP listed explicitly
- `trustedProxies` plus node public hosts are used when reading `X-Forwarded-For`
