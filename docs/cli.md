# Command Line Interface

Insi ships two binaries:

- `insid` — cluster server
- `insic` — HTTP client

Build them with `make all`. The binaries and a copy of `cluster.yaml` are written to `build/`.

## insid

```bash
insid --host --config cluster.yaml
insid --as node0 --config cluster.yaml
insid --new-cfg ./cluster.yaml
```

| Flag | Default | Meaning |
|------|---------|---------|
| `--config` | `cluster.yaml` | Cluster configuration file |
| `--host` | false | Start every node defined in the config |
| `--as` | empty | Start one node by ID, for example `node0` |
| `--new-cfg` | empty | Write a generated config to the given path and exit |

`--host` and `--as` are mutually exclusive. One of them is required unless `--new-cfg` is set.

On startup, `insid` loads the config, derives the root API key from `instanceSecret`, creates `{insiHome}` if needed, and generates a self-signed certificate under `{insiHome}/keys` when that directory is missing.

## insic

```bash
insic [flags] <command> [args...]
```

### Connection modes

**Config mode** is the default. `insic` reads `cluster.yaml` (or `--config`) and connects to `--target`, or to `defaultLeader` if `--target` is omitted.

**Direct mode** is used when `--public`, `--private`, `INSI_PUBLIC_ADDRESS`, or `INSI_PRIVATE_ADDRESS` is set. Direct mode cannot be combined with an explicit `--config`. If only one address is given, it is used for both public and private traffic. Addresses without a port get `:443`. The client always uses HTTPS.

### Flags

| Flag | Default | Meaning |
|------|---------|---------|
| `--config` | `cluster.yaml` | Cluster config for config mode |
| `--target` | empty | Node ID to contact |
| `--root` | false | Derive and use the system root key |
| `--public` | empty | Direct-mode public address |
| `--private` | empty | Direct-mode private address |

### Environment variables

| Variable | Meaning |
|----------|---------|
| `INSI_API_KEY` | Entity or root key when `--root` is not set |
| `INSI_PUBLIC_ADDRESS` | Direct-mode public address |
| `INSI_PRIVATE_ADDRESS` | Direct-mode private address |
| `INSI_INSTANCE_SECRET` | Required for `--root` in direct mode |
| `INSI_SKIP_VERIFY` | Set to `true` to skip TLS verification in direct mode |

In config mode, `--root` derives the root key from `instanceSecret` in the config file. TLS verification follows `clientSkipVerify`.

### Data commands

```bash
insic get <key>
insic set <key> <value>
insic setnx <key> <value>
insic cas <key> <old_value> <new_value>
insic bump <key> <value>
insic delete <key>
insic iterate prefix <prefix> [offset] [limit]

insic cache set <key> <value>
insic cache get <key>
insic cache delete <key>
insic cache setnx <key> <value>
insic cache cas <key> <old_value> <new_value>
insic cache iterate prefix <prefix> [offset] [limit]
```

Iterate defaults are offset `0` and limit `100` when those arguments are omitted.

### Blob commands

```bash
insic blob upload <key> <filepath>
insic blob download <key> <output_path>
insic blob delete <key>
insic blob iterate <prefix> [offset] [limit]
```

### Event commands

```bash
insic publish <topic> <data>
insic subscribe <topic>
insic purge
insic shake
```

`purge` disconnects this key's subscribers on the contacted node. `shake` disconnects them across the cluster and resets the subscriber count.

### Key, alias, and admin commands

```bash
insic --root api add <key_name>
insic --root api delete <key_value>
insic api verify <key_value>
insic api limits [key_value]
insic --root api set-limits <key_value> --disk N --mem N --events N --subs N --rps-data N --rps-event N

insic alias add
insic alias delete <alias_key>
insic alias list

insic --root admin ops
insic --root admin insight entity <root_api_key>
insic --root admin insight entities [offset] [limit]
insic --root admin insight entity-by-alias <alias>
```

`api limits` without a key returns limits for the current credential. Passing a key requires `--root`. Entity insight list defaults are offset `0` and limit `10`.

### Cluster and health

```bash
insic ping
insic join <leaderNodeID> <followerNodeID>
```

`join` requires config mode. It contacts the named leader and asks it to add the named follower.

### Process extension

```bash
insic --root ext process register <name> <path> [args...]
insic --root ext process list [offset] [limit]
insic --root ext process start <uuid>
insic --root ext process stop <uuid>
insic --root ext process restart <uuid>
insic --root ext process status <uuid>
```

Process routes require the system root key. See [process_extension.md](process_extension.md).

## Examples

```bash
# Create a key, then store a value with that key
insic --root api add myapp
export INSI_API_KEY='insi_...'
insic set user Alice
insic get user

# Talk to a remote node without a local config
export INSI_PUBLIC_ADDRESS=node0.example.com:8443
export INSI_PRIVATE_ADDRESS=node0.example.com:8446
export INSI_API_KEY="$KEY"
export INSI_SKIP_VERIFY=true
insic ping
```
