# Insi

A distributed data platform that provides persistent storage, caching, and real-time events through a unified HTTPS API. Built for developers who need a multi-tenant backend without running a separate database, cache, and pub/sub stack.

## What is Insi?

Insi is a Raft-backed data platform that combines several services behind one API:

- **Value Store**: Durable key-value storage
- **Cache**: In-memory key-value storage for temporary data
- **Events**: Real-time pub/sub over WebSockets
- **Multi-Tenancy**: Data isolation using API keys and entities
- **Clustering**: Built-in Raft consensus for fault tolerance

## Quick Start

### 1. Build Insi

```bash
git clone https://github.com/InsulaLabs/insi
cd insi
make all
```

This creates two binaries in `build/` and copies `cluster.yaml` next to them:

- `insid` — the database server
- `insic` — the command-line client
- `insiw` — optional local developer panel (`make insiw`)

### 2. Configure the cluster

Edit `cluster.yaml` before first start. The sample file uses camelCase keys and local HTTPS ports:

- Public API: `127.0.0.1:8443` (node0)
- Private/admin API: `127.0.0.1:8446` (node0)
- Raft: `127.0.0.1:2222` (node0)

`insid` requires TLS when `serverMustUseTLS` is true. If `insiHome/keys` is missing, the server generates a self-signed certificate on first launch. See [docs/configuration.md](docs/configuration.md).

### 3. Start the cluster

```bash
# Run every node defined in the config
./build/insid --host --config cluster.yaml

# Or run a single node
./build/insid --as node0 --config cluster.yaml
```

Exactly one of `--host` or `--as` is required.

### 4. Derive the root API key

The system root key is derived from `instanceSecret`:

1. SHA-256 of the secret
2. Hex-encode the digest
3. Base64-encode that hex string

```bash
# With a local cluster.yaml, insic can derive the root key for you
./build/insic --root ping
```

### 5. Create your first entity (API key)

```bash
./build/insic --root api add myapp
```

Export the returned key for later commands:

```bash
export INSI_API_KEY='insi_...'
```

### 6. Store and retrieve data

The sample cluster serves HTTPS with a self-signed certificate, so curl needs `-k`:

```bash
# Set a value
curl -k -X POST https://localhost:8443/db/api/v1/set \
  -H "Authorization: Bearer $INSI_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"key": "user", "value": "Alice"}'

# Get it back
curl -k "https://localhost:8443/db/api/v1/get?key=user" \
  -H "Authorization: Bearer $INSI_API_KEY"
```

The server also accepts a raw key in `Authorization` with no `Bearer` prefix. The official Go client sends the raw key.

## Core Concepts

### Entities and data isolation

Every application using Insi gets its own **entity** with a unique API key. An entity is an isolated workspace:

- **Automatic namespacing**: Keys and event topics are scoped to the entity
- **Resource limits**: Memory, disk, event, subscriber, and request-rate limits per entity
- **Aliases**: An entity root key can mint up to 16 subordinate keys that share the same data scope

### Data services

User-facing endpoints live on the **public** binding under `/db/api/v1`. Admin, join, internal, and process-extension endpoints live on the **private** binding.

#### 1. Value store (persistent)

```bash
POST /set                 # Store a key-value pair
GET  /get?key=            # Retrieve a value
POST /delete              # Remove a key
POST /setnx               # Set only if the key does not exist
POST /cas                 # Compare-and-swap
POST /bump                # Atomic integer increment/decrement
GET  /iterate/prefix      # List keys by prefix
```

#### 2. Cache (in-memory)

```bash
POST /cache/set
GET  /cache/get?key=
POST /cache/delete
POST /cache/setnx
POST /cache/cas
GET  /cache/iterate/prefix
```

Cache data is held in memory and is lost on restart. Cache mutations still go through Raft.

#### 3. Events (pub/sub)

```bash
POST /events              # Publish a JSON payload to a topic
GET  /events/subscribe    # WebSocket subscription (`?topic=`)
POST /events/purge        # Disconnect this key's subscribers on the current node
POST /events/shake        # Cluster-wide disconnect and subscriber-count reset
```

### Resource management

Every entity gets default limits that an administrator can change:

- Disk: 1 GB
- Memory: 250 MB
- Events: 1,000 per reset cycle
- Subscribers: 100 concurrent connections
- Data requests: 25 per second
- Event requests: 10 per second

## Examples

### Go with the FWI library

FWI is the high-level Go API. It manages entities and exposes scoped stores. See [docs/fwi.md](docs/fwi.md) and [examples/fwi-usage/main.go](examples/fwi-usage/main.go).

```go
package main

import (
    "context"
    "log"
    "log/slog"

    "github.com/InsulaLabs/insi/pkg/client"
    "github.com/InsulaLabs/insi/pkg/models"
    "github.com/InsulaLabs/insi/pkg/fwi"
)

func main() {
    ctx := context.Background()
    logger := slog.Default()

    fwiInstance, err := fwi.NewFWI(ctx, &client.Config{
        ConnectionType: client.ConnectionTypeRandom,
        Endpoints: []client.Endpoint{{
            PublicBinding:  "127.0.0.1:8443",
            PrivateBinding: "127.0.0.1:8446",
            ClientDomain:   "localhost",
        }},
        ApiKey:     "your-root-api-key",
        SkipVerify: true,
        Logger:     logger,
    }, logger)
    if err != nil {
        log.Fatal(err)
    }
    if err := fwiInstance.WaitForReady(ctx); err != nil {
        log.Fatal(err)
    }

    entity, err := fwiInstance.CreateOrLoadEntity(ctx, "myapp", models.Limits{})
    if err != nil {
        log.Fatal(err)
    }

    if err := entity.GetValueStore().Set(ctx, "user:123", "Alice"); err != nil {
        log.Fatal(err)
    }
    value, err := entity.GetValueStore().Get(ctx, "user:123")
    if err != nil {
        log.Fatal(err)
    }
    log.Println(value)

    _ = entity.GetCacheStore().Set(ctx, "session:abc", "user:123")
    _ = entity.GetEvents().Publish(ctx, "user-updates", "User Alice logged in")
}
```

### JavaScript

```javascript
const apiKey = 'your-api-key';
const baseUrl = 'https://localhost:8443/db/api/v1';

await fetch(`${baseUrl}/set`, {
  method: 'POST',
  headers: {
    'Authorization': `Bearer ${apiKey}`,
    'Content-Type': 'application/json'
  },
  body: JSON.stringify({
    key: 'user:123:profile',
    value: JSON.stringify({ name: 'Alice', email: 'alice@example.com' })
  })
});

const ws = new WebSocket(`wss://localhost:8443/db/api/v1/events/subscribe?topic=notifications`);
ws.onmessage = (event) => {
  console.log('Received:', event.data);
};
```

Browser WebSocket clients cannot set an `Authorization` header on the handshake in all environments. Prefer a server-side subscriber, or confirm your runtime can attach the API key.

## Documentation

- **[Configuration](docs/configuration.md)** — `cluster.yaml` schema and data directories
- **[CLI](docs/cli.md)** — `insid` and `insic` commands
- **[Operational Guide](docs/operational_guide.md)** — operations, backup, and troubleshooting
- **[API Keys and Security](docs/api_keys.md)** — authentication, aliases, and entity lifecycle
- **[Value Store and Cache](docs/value_store_and_cache.md)** — key-value APIs
- **[Events](docs/events.md)** — publish, subscribe, purge, and shake
- **[Clustering](docs/clustering_and_distribution.md)** — multi-node deployment
- **[Admin APIs](docs/admin_and_system_apis.md)** — private-binding management endpoints
- **[Rate Limiting and Security](docs/rate_limiting_and_security.md)** — IP filters, tokens, and quotas
- **[HTTP Client Spec](docs/client.md)** — request and response shapes
- **[FWI](docs/fwi.md)** — high-level Go library
- **[Process Extension](docs/process_extension.md)** — node-local process manager

## Production Deployment

### Multi-node cluster

Use camelCase keys. Every node needs unique `nodeSecret` values and reachable bindings:

```yaml
instanceSecret: "your-secure-secret"
rootPrefix: "your-root-prefix"
defaultLeader: "node0"
insiHome: "/var/lib/insi"
serverMustUseTLS: true
clientSkipVerify: false
tls:
  cert: "/var/lib/insi/keys/server.crt"
  key: "/var/lib/insi/keys/server.key"
permittedIPs:
  - "10.0.0.10"
  - "*"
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

`*` is honored only on public routes. Private routes require an exact IP match. An empty `permittedIPs` list denies all traffic.

Start each node with `--as <nodeId>`, or start every local node with `--host`. Non-leader nodes auto-join `defaultLeader` on first launch.

### Monitoring

Admin endpoints are on the **private** binding:

```bash
# Node operations per second
curl -k -H "Authorization: Bearer $ROOT_KEY" \
  https://localhost:8446/db/api/v1/admin/metrics/ops

# Entity resource usage
curl -k -X POST -H "Authorization: Bearer $ROOT_KEY" \
  -H "Content-Type: application/json" \
  -d '{"offset":0,"limit":50}' \
  https://localhost:8446/db/api/v1/admin/insight/entities
```

## Development and Testing

```bash
# Go unit tests
make test

# Integration tests (requires make all first)
cd tests && bash run-all.sh
```

## Building

```bash
make all      # Development binaries in build/
make prod     # Stripped production binaries
make test     # Unit tests
make clean    # Remove build artifacts
make cross    # Cross-compile insid and insic
make insiw    # Local developer panel (requires npm)
```

## Local developer panel

`insiw` is a localhost UI for exercising the `insid` and `insic` binaries you already built. It does not embed those programs as a library.

```bash
make all
make insiw
INSID_BIN=./build/insid INSIC_BIN=./build/insic ./build/insiw
```

Optional environment:

- `INSIW_ADDR` — loopback listen address, default `127.0.0.1:4173`
- `INSIW_DATA` — directory for `keys.json`, uploaded YAML, and session state, default current working directory

Open `http://127.0.0.1:4173`, load a `cluster.yaml`, then start nodes, manage API keys, and run `insic` commands from the panel.

## Architecture

- **Storage**: BadgerDB on disk for values; in-memory BadgerDB for cache
- **Consensus**: HashiCorp Raft
- **Writes**: Followers reverse-proxy write requests to the current leader
- **Reads**: Any node can serve reads from its local FSM state
- **Isolation**: User keys and event topics are prefixed with the entity data-scope UUID
