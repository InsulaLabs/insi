# Clustering and Distribution

Insi uses HashiCorp Raft so a cluster shares one replicated state machine. Writes are applied on the leader. Followers keep a copy of the log and FSM state.

## Roles

**Leader**

- Applies writes and admin mutations
- Coordinates replication
- Accepts cluster membership changes
- Runs tombstone and blob garbage-collection loops

**Follower**

- Serves local reads
- Accepts event subscriptions locally and asks the leader to reserve a slot
- Reverse-proxies ordinary write requests to the leader
- Joins the cluster automatically on first launch

**Default leader**

`defaultLeader` is the node other members contact to join after a fresh start.

## Configuration

YAML keys are camelCase:

```yaml
instanceSecret: "shared-cluster-secret"
rootPrefix: "cluster-root-prefix"
defaultLeader: "node0"
insiHome: "/var/lib/insi"
clientSkipVerify: false
serverMustUseTLS: true
tls:
  cert: "/var/lib/insi/keys/server.crt"
  key: "/var/lib/insi/keys/server.key"
nodes:
  node0:
    publicBinding: "0.0.0.0:8443"
    privateBinding: "0.0.0.0:8446"
    raftBinding: "0.0.0.0:2222"
    clientDomain: "node0.example.com"
    nodeSecret: "node0-secret"
  node1:
    publicBinding: "0.0.0.0:8444"
    privateBinding: "0.0.0.0:8447"
    raftBinding: "0.0.0.0:2223"
    clientDomain: "node1.example.com"
    nodeSecret: "node1-secret"
```

Bindings:

- **publicBinding**: client API
- **privateBinding**: admin, join, internal replication, process extension
- **raftBinding**: Raft transport
- **clientDomain**: optional hostname used when building leader URLs
- **nodeSecret**: unique per node; used for node identity

See [configuration.md](configuration.md) for the full schema.

## Auto-join

On first launch, a node that is not `defaultLeader` and is not already in the Raft configuration:

1. Resolves the default leader's private binding, substituting `clientDomain` when set
2. Sends `GET /db/api/v1/join?followerId=<nodeId>&followerAddr=<raftAddr>`
3. Authenticates with `Authorization: Bearer <root key>`
4. Uses HTTPS when TLS is configured
5. Honors `clientSkipVerify` for the join client

The join route is private and root-only. A follower that receives a join request proxies it to the current leader.

## Manual join

```bash
curl -k -H "Authorization: Bearer $ROOT_KEY" \
  "https://leader-private-host:8446/db/api/v1/join?followerId=node2&followerAddr=192.168.1.100:2224"
```

`insic join <leaderNodeID> <followerNodeID>` performs the same operation from `cluster.yaml`.

## Writes and reads

**Writes** (`set`, `delete`, blob upload, event publish, admin mutations, and similar):

1. If the node is not leader, it reverse-proxies the HTTP request to the leader
2. The leader appends the operation to the Raft log
3. A majority must acknowledge the entry
4. Each node applies the entry to its FSM
5. The client receives the leader's status and body

If the leader cannot be resolved, the follower returns `503`. If the proxy call fails, it returns `502`.

If a forwarded request is a WebSocket upgrade, the write-forwarding helper returns `307 Temporary Redirect` instead of proxying. Event subscribe does not use that helper: any node can accept the socket and request a slot from the leader.

**Reads** (`get`, iterate, blob download, ping, caller limits, event subscribe) can be served by any node. Follower reads can lag the leader by the replication delay.

## Internal cluster APIs

Private binding, system root key:

```
GET  /db/internal/v1/blob/download?key=&scope=
POST /db/internal/v1/subscriptions/request_slot
POST /db/internal/v1/subscriptions/release_slot
```

Private routes require an exact `permittedIPs` match. `"*"` does not open private routes.

## Quorum

Raft needs a majority to elect a leader and commit writes.

| Cluster size | Failures tolerated | Typical use |
|--------------|--------------------|-------------|
| 1 | 0 | Development |
| 3 | 1 | Small production |
| 5 | 2 | Larger production |

Use an odd number of nodes. A minority partition cannot commit writes.

## Data layout

Under `insiHome`:

- `keys/` — TLS certificate and key if generated locally
- `{nodeId}.lock` — first-launch lock
- `{nodeId}/raft_data/` — Raft log, `bolt.db`, and snapshots
- `{nodeId}/{nodeId}/values/` — persistent Badger value store
- `{nodeId}/blobs/` — blob files
- `{nodeId}/{nodeId}.identity.encrypted` — node identity
- `{nodeId}/extensions/process/` — process extension state

Cache state is in memory and is not stored on disk.

## Operations

- Prefer `--as <nodeId>` in production so each host runs one node
- `--host` starts every node in the local config, which is useful for development
- Keep `instanceSecret`, `rootPrefix`, and TLS material consistent across the cluster
- Give each node a unique `nodeSecret`
- Back up `raft_data`, the values directory, and blobs together with `cluster.yaml`

## Troubleshooting

**Auto-join fails**: Check private-binding reachability, `instanceSecret`, TLS trust, and `permittedIPs` on the leader.

**Writes return 503 or 502**: The contacted node cannot find or reach the leader.

**Private routes return 403**: Add the client IP to `permittedIPs`. `"*"` is not enough for admin or internal routes.
