# Process Extension

`insid` loads a node-local process manager from `internal/extensions/process`. It can register a binary, start and stop it, and report status. Process state is not replicated through Raft. Each node manages the processes registered on that node.

## Authentication and binding

All process routes are on the **private** binding and require the system root key.

The Go client treats `db/api/v1/extension/` as a private path.

## HTTP API

| Method | Path | Purpose |
|--------|------|---------|
| `GET` | `/db/api/v1/extension/process/list?offset=&limit=` | List processes on this node |
| `POST` | `/db/api/v1/extension/process/register` | Register a process |
| `POST` | `/db/api/v1/extension/process/start` | Start a process |
| `POST` | `/db/api/v1/extension/process/stop` | Stop a process |
| `POST` | `/db/api/v1/extension/process/restart` | Restart a running process |
| `POST` | `/db/api/v1/extension/process/status` | Get one process |

### List

Defaults: `offset=0`, `limit=100`. `limit` is accepted only when it is between 1 and 1000.

```json
{
  "processes": [
    {
      "uuid": "...",
      "name": "worker",
      "status": "stopped",
      "node_name": "node0",
      "node_id": "..."
    }
  ],
  "node_info": {
    "node_name": "node0",
    "node_id": "..."
  }
}
```

Status values: `running`, `starting`, `error`, `stopped`.

### Register

```json
{
  "name": "worker",
  "target_path": "/usr/local/bin/worker",
  "args": ["--config", "/etc/worker.yaml"]
}
```

`name` and `target_path` are required. Success:

```json
{
  "success": true,
  "uuid": "...",
  "message": "Process registered successfully"
}
```

The new process starts in `stopped` state.

### Start, stop, restart, status

Command body:

```json
{ "uuid": "..." }
```

Start, stop, and restart return:

```json
{ "return_code": 0, "message": "Process started successfully" }
```

If start is called on a running process, the handler returns success with `Process already running`. If stop is called on a process that is not running, it returns `Process already stopped`. Restart of a non-running process returns `Process already stopped` and does not start it.

Status returns the process object. Unknown UUIDs return `404`.

## Persistence

Registered processes are stored at:

```
{insiHome}/{nodeId}/extensions/process/processes.json
```

On node start, the extension restores that registry.

## CLI

Use `--target` when you need to manage processes on a specific node, because the registry is node-local.

```bash
insic --root --target node0 ext process register worker /usr/local/bin/worker --config /etc/worker.yaml
insic --root --target node0 ext process list
insic --root --target node0 ext process start <uuid>
insic --root --target node0 ext process status <uuid>
insic --root --target node0 ext process stop <uuid>
insic --root --target node0 ext process restart <uuid>
```

All process HTTP routes require the root key, including list.
