# Blob Storage

Insi stores binary objects as files on each node and keeps blob metadata in the Raft-backed key-value store. Uploads and deletes are leader operations. Downloads can be served by any node that has the file.

## Architecture

1. **Physical storage**: `{insiHome}/{nodeId}/blobs/{data_scope_uuid}/{sha256(key)}`
2. **Metadata**: JSON records in the FSM under `blob:{data_scope_uuid}:{key}`

Hashing the user key keeps special characters out of filesystem paths.

### Metadata

```json
{
  "key": "reports/q1.pdf",
  "owner_uuid": "...",
  "data_scope_uuid": "...",
  "node_id": "node0",
  "node_identity_uuid": "...",
  "size": 2048,
  "hash": "<sha256 of content>",
  "uploaded_at": "2026-12-19T14:00:00Z",
  "original_name": "q1.pdf"
}
```

`original_name` is omitted when empty.

## Public endpoints

All public blob routes require a user API key and count against the data rate limit.

| Endpoint | Behavior |
|----------|----------|
| `POST /db/api/v1/blob/set` | Multipart upload. Form fields: `key` and file field `blob`. |
| `GET /db/api/v1/blob/get?key=` | Raw file download |
| `POST /db/api/v1/blob/delete` | Create a tombstone. Success is `202 Accepted`. |
| `GET /db/api/v1/blob/iterate/prefix?prefix=&offset=&limit=` | List keys. Response: `{ "data": ["key1"] }` |

Iterate defaults: missing `offset` becomes `0`, missing or non-positive `limit` becomes `100`. Tombstoned keys are omitted. An empty iterate result returns `404`.

### Upload rules

- Existing metadata is rejected with `400` and `X-Blob-Already-Exists: true`. Blobs are not overwritten in place.
- If a tombstone still exists for the key, upload is rejected with `400`, `X-Blob-Tombstone-Exists: true`, and `X-Time-Until-Next-Tombstone-Cycle`.
- Disk quota failures return `400` with `X-Current-Disk-Usage` and `X-Disk-Usage-Limit`.

## Internal endpoint

- `GET /db/internal/v1/blob/download?key=<key>&scope=<data_scope_uuid>`
- Private binding, system root key
- Used by followers to fetch a blob from the node that accepted the upload

## Upload and replication

1. The client uploads to any node. A follower reverse-proxies the write to the leader.
2. The leader checks rate limits, rejects duplicates and active tombstones, and checks disk quota.
3. The leader streams the file to a temporary path while hashing content with SHA-256, then moves it into the final blob path.
4. Metadata is committed through Raft, disk usage is incremented, and the leader publishes `_:blob:uploaded` with the metadata JSON.
5. Followers that receive the event download the file through the internal GET endpoint, verify the hash, and store the file locally.

## Download

1. Any node can serve `GET /db/api/v1/blob/get?key=`.
2. If a tombstone exists for the metadata key, the node returns `404`.
3. Otherwise the node serves the local file.

## Deletion

1. Delete is proxied to the leader.
2. The leader writes `_:blob:tombstone:blob:{data_scope_uuid}:{key}` with an RFC3339 timestamp, decrements disk usage, and returns `202`.
3. Gets treat the blob as gone while the tombstone exists.
4. Every 30 seconds, the leader scans blob tombstones. For each one it publishes `_:blob:deleted`, deletes the metadata, then deletes the tombstone. Each node removes its local file when it applies the delete event.
5. A tombstone whose metadata is already gone is cleaned up.

Re-uploading the same key is blocked until that tombstone cycle finishes.

## Replication retries

- Failed downloads retry 5 times with linear backoff of 1 to 5 seconds
- After those retries fail, another cycle is scheduled after 10 seconds
- Each node uses a local retry topic `<node_name>:blob:retry`

## Entity deletion

When an API key is tombstoned, the key-cleanup runner iterates `blob:<data_scope_uuid>:` metadata, publishes `_:blob:deleted` for each blob, and deletes the metadata records.

## Constants

- Tombstone cycle: 30 seconds
- Download retries: 5
- Back-burner retry delay: 10 seconds
- Topics: `_:blob:uploaded`, `_:blob:deleted`, `<node_name>:blob:retry`

## CLI

```bash
insic blob upload reports/q1.pdf ./q1.pdf
insic blob download reports/q1.pdf ./q1.pdf
insic blob iterate reports/ 0 100
insic blob delete reports/q1.pdf
```
