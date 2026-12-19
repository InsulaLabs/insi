# FWI

FWI (`github.com/InsulaLabs/insi/fwi`) is the high-level Go library for Insi. It uses a root client to create and load entities, then gives each entity scoped access to values, cache, events, blobs, and aliases.

See [examples/fwi-usage/main.go](../examples/fwi-usage/main.go) for a complete program.

## Create an FWI instance

```go
fwiInstance, err := fwi.NewFWI(ctx, &client.Config{
    ConnectionType: client.ConnectionTypeRandom,
    Endpoints: []client.Endpoint{{
        PublicBinding:  "127.0.0.1:8443",
        PrivateBinding: "127.0.0.1:8446",
        ClientDomain:   "localhost",
    }},
    ApiKey:     rootApiKey,
    SkipVerify: true,
    Logger:     logger,
}, logger)
if err != nil {
    return err
}
if err := fwiInstance.WaitForReady(ctx); err != nil {
    return err
}
```

`NewFWI` requires a non-empty `ApiKey`. That key must be the system root key, because FWI creates entity API keys and stores entity records. `WaitForReady` blocks until the initial entity scan finishes.

`ConnectionTypeDirect` always uses the first endpoint. `ConnectionTypeRandom` picks one endpoint from the list.

## Entities

```go
entity, err := fwiInstance.CreateOrLoadEntity(ctx, "myapp", models.Limits{})
```

| Method | Behavior |
|--------|----------|
| `CreateEntity` | Creates a new entity. Fails if the name already exists. |
| `CreateOrLoadEntity` | Returns the existing entity or creates one |
| `GetEntity` | Loads by name |
| `GetAllEntities` | Returns every stored entity |
| `DeleteEntity` | Deletes the entity key and record |
| `UpdateEntityLimits` | Merges provided limit fields |
| `GetOpsPerSecond` | Node ops/sec metrics |
| `IsReady` / `WaitForReady` | Initial sync status |

Entity records are stored in the root key's value store under `entity_record:<uuid>`.

When `CreateEntity` receives empty limit fields, FWI fills:

- Memory: 1 GB
- Disk: 1 GB
- Events: 1,000
- Subscribers: 100
- Data RPS: 25
- Event RPS: 10

Memory cannot exceed disk. These FWI defaults differ from the server defaults applied by `POST /admin/api/create` alone, which use 250 MB memory.

An `Entity` exposes:

- `GetName()`, `GetKey()`, `GetUUID()`
- `GetValueStore()`, `GetCacheStore()`
- `GetEvents()`, `GetBlobs()`, `GetAliasManager()`
- `Bump(ctx, key, delta)`
- `GetUsageInfo(ctx)`
- `GetFS()` — virtual filesystem; see below

## Value store and cache

Both stores implement the same `KV` interface:

```go
vs := entity.GetValueStore()
if err := vs.Set(ctx, "user:123", "Alice"); err != nil {
    return err
}
value, err := vs.Get(ctx, "user:123")
keys, err := vs.IterateKeys(ctx, "user:", 0, 100)
err = vs.SetNX(ctx, "lock", "owner")
err = vs.CompareAndSwap(ctx, "user:123", "Alice", "Alicia")
err = vs.Delete(ctx, "user:123")
```

`PushScope` and `PopScope` add an extra prefix segment joined with `.`:

```go
vs.PushScope("tenant-a")
_ = vs.Set(ctx, "profile", "...")
vs.PopScope()
```

Cache uses the same methods against the in-memory store.

## Events

```go
events := entity.GetEvents()
_ = events.Publish(ctx, "updates", map[string]any{"id": 123})

go events.Subscribe(ctx, "updates", func(data any) {
    // data is the decoded event payload
})

n, err := events.Purge(ctx) // purges this entity on every configured node
```

Topics are additionally scoped by FWI when `PushScope` is used.

## Blobs

```go
blobs := entity.GetBlobs()
_ = blobs.Set(ctx, "readme.txt", "hello")
_ = blobs.SetReader(ctx, "archive.bin", reader)
rc, err := blobs.Get(ctx, "readme.txt")
_ = blobs.Delete(ctx, "readme.txt")
keys, err := blobs.IterateKeys(ctx, "", 0, 100)
```

## Aliases

```go
alias, err := entity.GetAliasManager().MakeAlias(ctx)
aliases, err := entity.GetAliasManager().ListAliases(ctx)
err = entity.GetAliasManager().DeleteAlias(ctx, alias)
```

## Virtual filesystem

`entity.GetFS()` returns an `FS` implementation backed by the value store and blob store. The package marks this filesystem as not ready for general use. [examples/fwi-fs/main.go](../examples/fwi-fs/main.go) exercises the current API.

## Lower-level client

If you do not need entity management, use `github.com/InsulaLabs/insi/client` directly:

```go
c, err := client.NewClient(&client.Config{
    ConnectionType: client.ConnectionTypeDirect,
    Endpoints: []client.Endpoint{{
        PublicBinding:  "127.0.0.1:8443",
        PrivateBinding: "127.0.0.1:8446",
        ClientDomain:   "localhost",
    }},
    ApiKey:     apiKey,
    SkipVerify: true,
    Logger:     logger,
})
```

The HTTP mapping for that client is in [client.md](client.md).
