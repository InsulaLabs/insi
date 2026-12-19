# Event and Subscription System

Insi provides topic-based pub/sub. Clients publish JSON payloads over HTTP and subscribe over WebSockets. Topics are scoped to the authenticating entity. Subscription slots are coordinated through the Raft leader so per-key connection limits hold across the cluster.

## Architecture

1. **Publish**: `POST /db/api/v1/events` commits the event through Raft. Every node then fans the event out to local subscribers.
2. **Subscribe**: `GET /db/api/v1/events/subscribe?topic=<topic>` upgrades to a WebSocket on the node the client contacted.
3. **Slot management**: Followers ask the leader to reserve and release subscription slots on the private binding.

### Event structures

Publish body:

```json
{ "topic": "user:updates", "data": { "id": 123 } }
```

Messages delivered to subscribers:

```json
{
  "topic": "<data_scope_uuid>:user:updates",
  "data": { "id": 123 },
  "emitted_at": "2026-12-19T14:00:00Z"
}
```

The delivered `topic` includes the entity data-scope prefix.

### Tenant scoping

If an entity with data scope `entity-123` publishes to `user:updates`, the internal topic is `entity-123:user:updates`. Subscribers using the same entity only receive events for that scope.

## Public endpoints

These routes are on the public binding and require a user API key.

| Endpoint | Purpose |
|----------|---------|
| `POST /db/api/v1/events` | Publish. Non-POST returns `405`. |
| `GET /db/api/v1/events/subscribe?topic=` | WebSocket subscribe |
| `POST` or `DELETE /db/api/v1/events/purge` | Disconnect this entity's subscribers on **this node** |
| `POST` or `DELETE /db/api/v1/events/shake` | Cluster-wide disconnect and subscriber-count reset |

### Purge

Purge runs on the node that receives the request. It closes matching local WebSocket sessions and returns:

```json
{
  "success": true,
  "key_uuid": "...",
  "disconnected_sessions": 2
}
```

### Shake

Shake is leader-coordinated. The leader raises the subscriber counter so new subscriptions are blocked, asks every configured node to purge the entity, then sets the subscriber count to `0`.

```json
{
  "success": true,
  "disconnected_sessions": 5
}
```

## Internal endpoints

These routes are on the private binding and require the system root key.

- `POST /db/internal/v1/subscriptions/request_slot`
- `POST /db/internal/v1/subscriptions/release_slot`

Request body:

```json
{ "data_scope_uuid": "..." }
```

A granted slot returns `200`. A denied slot or a request that did not land on the leader returns `503`.

## Publish flow

1. The client posts `{ "topic", "data" }` to `/db/api/v1/events`.
2. A follower reverse-proxies the request to the leader.
3. The leader authenticates the key and applies the event rate limit.
4. The leader checks the daily event quota:
   - When usage first reaches the limit, it records a reset timestamp and rejects the request
   - Later publishes within 24 hours of that timestamp are rejected
   - After 24 hours, usage and the timestamp reset and the publish proceeds
5. Quota rejection is `400 Bad Request` with `X-Current-Events` and `X-Events-Limit`. The body is `Daily event limit reached. Please try again tomorrow.` or `Daily event limit exceeded. Please try again tomorrow.`
6. The leader prefixes the topic, commits the event through Raft, and increments the event usage counter.
7. Every node delivers the event to local subscribers of the prefixed topic.

## Subscribe flow

1. The client opens a WebSocket to `/db/api/v1/events/subscribe?topic=<topic>` on any node. The contacted node keeps the socket; it does not proxy the subscription to the leader.
2. The node authenticates the key and applies the event rate limit.
3. The node requests a subscription slot. The leader increments the entity subscriber count if the limit allows it. A follower calls the leader's internal `request_slot` endpoint.
4. If the slot is denied, the node returns `503` with `subscriber limit exceeded`.
5. If `topic` is missing, the node returns `400` and releases the slot.
6. The node then checks `sessions.maxConnections`. If the node is full, it returns `503` and releases the slot.
7. On success, the connection is upgraded and registered for the prefixed topic.

## Disconnect flow

When the socket closes, the node unregisters the local session and releases the slot. The leader decrements the count locally. A follower sends a fire-and-forget `release_slot` request to the leader.

## WebSocket behavior

- The server sends periodic ping frames. `pingPeriod` is 54 seconds (`pongWait * 9 / 10`).
- Inbound messages are limited to 512 bytes.
- Each session has a send buffer of 256 messages.
- `writeWait` is 10 seconds.
- Read deadlines are not used to enforce `pongWait`; the read pump clears the deadline.

## Connection and quota limits

- Per-entity subscriber limit, default 100
- Per-node `sessions.maxConnections`
- Per-entity event quota, default 1,000
- Per-entity event RPS limit, default 10

## Error handling

- **401 Unauthorized**: Invalid or missing API key
- **400 Bad Request**: Missing topic, malformed JSON, or event quota exceeded
- **405 Method Not Allowed**: Publish with a method other than POST; purge/shake with a method other than POST or DELETE
- **429 Too Many Requests**: Rate limit exceeded
- **503 Service Unavailable**: Subscriber or node connection limit exceeded

## CLI

```bash
insic publish user-updates '{"id":123}'
insic subscribe user-updates
insic purge
insic shake
```
