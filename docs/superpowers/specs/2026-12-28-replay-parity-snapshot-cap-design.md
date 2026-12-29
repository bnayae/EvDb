# Replay parity, part 1: drop the typed snapshot adapter, cap snapshot reads at an offset

**Status:** Approved (owner, 2026-12-28)
**Date:** 2026-12-28
**Release:** 7.0.0 (major)
**Parent:** [Time-travel replay draft](2026-12-13-time-travel-replay-design.md)
**Terms:** [GLOSSARY.md](../../../GLOSSARY.md)

## Intent

The first milestone of time travel is **parity with eventualize-js replay**
(`factory.goToOffset(...)` and a read-only stream that moves forward; see
`eventualize-js/docs/guides/replay.md`). The behavior should match. The code
should follow EvDb's own patterns: generator-emitted typed APIs, `IEvDb*`
abstractions, the storage adapter layering, and the OTel conventions. It is not
a port of the TypeScript shapes.

Work starts with the riskiest part: the storage adapter capability that replay
needs and EvDb lacks. That capability is "the latest snapshot of a view **at or
before** offset N". This document covers that part and a cleanup that makes it
smaller. The read-only stream and `GoToOffsetAsync` come in part 2.

## Goals

1. **Remove the typed snapshot adapter** (`IEvDbTypedStorageSnapshotAdapter`,
   `EvDbTypedStorageStreamAdapter`, `IEvDbTypedSnapshotStorageAdapterFactory`,
   and the generic `EvDbStoredSnapshotResult<TState>` / `EvDbStoredSnapshotData<TState>`;
   the base records stay, see API changes item 5).
2. **Cap snapshot reads at an offset** on every built-in adapter: Relational
   (Postgres and SQL Server), MongoDB and Testing.
3. **Pass the cap through to the view factory**, so that core code (part 2)
   can load each view's snapshot for a starting offset.

## Non-goals

- The read-only stream, `GoToOffsetAsync`, outbox messages computed again,
  telemetry for replay: part 2.
- Event paging. It needs no interface change: every adapter already reads in
  batches (`EvDbGetEventsParameters.BatchSize` / `ContinueFrom`), and on
  `origin/main` each batch closes its reader before the next one. Part 2 stops
  enumerating after a page.
- Locate (by time, event type or payload), diff, the viewer, vector search.

## Anti-goals

- A silent behavior change for existing callers. Without the cap, every read
  returns exactly what it returns today: the newest snapshot.
- A second code path in core for adapters that do or don't support the cap.

## Why remove the typed adapter

- No external use was found (2026-12-28). nuget.org's "Used by" for
  `EvDb.Core` / `EvDb.Abstractions` lists only EvDb's own packages. Every
  public GitHub hit for the interface and decorator is in
  `outsidenote/eventualize`. Download counts are mostly noise: the test and
  demo packages have downloads in the same range as Core.
- It is only half alive: its save path is compiled out
  (`#if TYPED_STORAGE_ADAPTER` in `EvDbView.cs`), and its Postgres DI
  registration is commented out. Its only user is the EF integration test.
- It decorates the snapshot read path, so every change to snapshot reads (such
  as this cap) has to be made and tested twice.

The owner decided to remove it in 7.0.0.

## Approaches considered for the cap

| | Approach | Trade-off |
| --- | --- | --- |
| A | New overload with a default interface body that reads the newest snapshot and discards it when it is past the cap | Non-breaking. An adapter without it silently falls back to a full fold (slower, not wrong). Two methods. |
| **B** | **Optional `long? maxOffset = null` on the existing `GetSnapshotAsync`** | One method, no silent fallback. Breaks implementers and positional `CancellationToken` callers. Acceptable in a major release with no external implementers found. |
| C | Separate opt-in capability interface that core checks with `is` | Type checks and two paths in core for something every built-in adapter supports. Better kept for Locate, where support really differs by database. |

**Picked: B** (owner, 2026-12-28).

## Design

### Contract

```csharp
// EvDb.Abstractions/Interfaces/Storage/IEvDbStorageSnapshotAdapter.cs
Task<EvDbStoredSnapshotResult> GetSnapshotAsync(
        EvDbViewAddress viewAddress,
        long? maxOffset = null,
        CancellationToken cancellation = default);
```

- `maxOffset == null`: the newest snapshot. Same as today.
- `maxOffset == N`: the newest snapshot whose offset is `<= N`, or
  `EvDbStoredSnapshotResult.Empty` (offset 0) when there is none.
- `maxOffset < 0`: `ArgumentOutOfRangeException`. (Builder's call: where to
  validate, in the adapter or in the caller. One place, tested.)

### API changes (public surface, before and after)

#### 1. Snapshot adapter: optional cap (`EvDb.Abstractions/Interfaces/Storage/IEvDbStorageSnapshotAdapter.cs`)

```diff
 public interface IEvDbStorageSnapshotAdapter
 {
     Task<EvDbStoredSnapshotResult> GetSnapshotAsync(
                                 EvDbViewAddress viewAddress,
+                                long? maxOffset = null,
                                 CancellationToken cancellation = default);

     Task StoreSnapshotAsync(
         EvDbStoredSnapshotData snapshotData,
         CancellationToken cancellation = default);
 }
```

#### 2. View factory: passes the cap through (`EvDb.Abstractions/Interfaces/Views/IEvDbViewFactory.cs`)

```diff
 public interface IEvDbViewFactory
 {
     string ViewName { get; }

     IEvDbViewStore CreateEmpty(EvDbStreamAddress address,
         JsonSerializerOptions? options,
         TimeProvider? timeProvider = null);

     Task<IEvDbViewStore> GetAsync(
         EvDbViewAddress address,
         JsonSerializerOptions? options,
         TimeProvider? timeProvider = null,
+        long? maxOffset = null,
         CancellationToken cancellationToken = default);
 }
```

#### 3. Generated view factory (emitted by `EvDbGenerator.cs`): no typed branch, cap passed on

```diff
 internal partial class {View}Factory: IEvDbViewFactory
 {
-    private readonly IEvDbTypedStorageSnapshotAdapter? _typedStorageAdapter;
-    private readonly IEvDbStorageSnapshotAdapter? _storageAdapter;
+    private readonly IEvDbStorageSnapshotAdapter _storageAdapter;

     public {View}Factory(IServiceProvider serviceProvider, ILogger<{View}> logger)
     {
-        _typedStorageAdapter = serviceProvider.GetKeyedService<IEvDbTypedStorageSnapshotAdapter>("{stream}:{view}");
-        if(_typedStorageAdapter == null)
-        {
-            _storageAdapter =
-                serviceProvider.GetKeyedService<IEvDbStorageSnapshotAdapter>("{stream}:{view}") ??
-                serviceProvider.GetRequiredKeyedService<IEvDbStorageSnapshotAdapter>("{stream}");
-        }
+        _storageAdapter =
+            serviceProvider.GetKeyedService<IEvDbStorageSnapshotAdapter>("{stream}:{view}") ??
+            serviceProvider.GetRequiredKeyedService<IEvDbStorageSnapshotAdapter>("{stream}");
         _logger = logger;
     }

     async Task<IEvDbViewStore> IEvDbViewFactory.GetAsync(
                             EvDbViewAddress viewAddress,
                             JsonSerializerOptions? options,
                             TimeProvider? timeProvider,
+                            long? maxOffset,
                             CancellationToken cancellationToken)
     {
-        if(_typedStorageAdapter != null && _typedStorageAdapter.CanHandle<{State}>(viewAddress))
-        { ... typed snapshot path ... }
-        EvDbStoredSnapshotResult snapshot = await _storageAdapter!.GetSnapshotAsync(viewAddress, cancellationToken);
+        EvDbStoredSnapshotResult snapshot =
+            await _storageAdapter.GetSnapshotAsync(viewAddress, maxOffset, cancellationToken);
         return new {View}(viewAddress, _storageAdapter, timeProvider, _logger, snapshot, options);
     }
 }
```

#### 4. Views: typed constructors removed (`EvDb.Core/View/EvDbView.cs`, and the generated `{View}Base` / `{View}` from `ViewGenerator.cs`)

```diff
 public abstract class EvDbView<TState> : EvDbView, IEvDbViewStore<TState>
 {
-    private readonly IEvDbTypedStorageSnapshotAdapter? _typedStorageAdapter;
-
     protected EvDbView(EvDbViewAddress address,
                        EvDbStoredSnapshotResult snapshot,
                        IEvDbStorageSnapshotAdapter storageAdapter,
                        TimeProvider? timeProvider, ILogger logger,
                        JsonSerializerOptions? options) { ... }

-    protected EvDbView(EvDbViewAddress address,
-                       EvDbStoredSnapshotResult<TState> snapshot,
-                       IEvDbTypedStorageSnapshotAdapter typedStorageAdapter,
-                       TimeProvider? timeProvider, ILogger logger,
-                       JsonSerializerOptions? options) { ... }
-
-#if TYPED_STORAGE_ADAPTER
-   protected override async Task<bool> OnCustomSave(CancellationToken cancellation) { ... }
-#endif
 }
```

The generated `{View}Base` and `{View}` each lose the same two constructors:
`(address, IEvDbTypedStorageSnapshotAdapter, timeProvider, logger, options)` and
`(address, IEvDbTypedStorageSnapshotAdapter, timeProvider, logger, EvDbStoredSnapshotResult<TState>, options)`.

#### 5. Deleted types

```diff
-public interface IEvDbTypedStorageSnapshotAdapter            // EvDb.Core
-public interface IEvDbTypedSnapshotStorageAdapterFactory     // EvDb.Core
-public abstract class EvDbTypedStorageStreamAdapter          // EvDb.Core
-public partial record EvDbStoredSnapshotResult<TState>       // EvDb.Abstractions
-public partial record EvDbStoredSnapshotData<TState>         // EvDb.Abstractions (if nothing else uses it)
```

Kept: `EvDbStoredSnapshotResultBase` and `EvDbStoredSnapshotDataBase`. The
non-generic `EvDbStoredSnapshotResult` / `EvDbStoredSnapshotData` derive from
them, so deleting them would change those records' base types for no gain.
(My call. Folding them away is a later cleanup.)

**Unchanged:** `IEvDbStorageStreamAdapter` (events are already read in
batches), `IEvDbStreamFactory<T>.GetAsync` (it reads without a cap), and the
DI registration methods that are not commented out.

### Adapters

| Adapter | Change |
| --- | --- |
| Relational base (`EvDbRelationalStorageAdapter`, `OnGetSnapshotAsync`) | Pass `maxOffset` into the query parameters. |
| Postgres / SQL Server `QueryProvider.CreateSnapshotQueries` | Filter by offset when the cap is set. Builder's call: one template with a NULL-tolerant check, or a second template (`GetSnapshotAtOrBefore`) in `EvDbSnapshotAdapterQueryTemplates`. With Npgsql, a NULL parameter in `@p IS NULL` needs an explicit type, so a second template is the safer default. |
| MongoDB | Add `Lte(Fields.Snapshot.Offset, maxOffset)` to the view-address filter. The existing sort is newest first. |
| Testing | Filter the in-memory snapshots by offset before taking the newest. |
| `EvDbView.NonStorageSnapshotAdapter` | Signature update only. |

The existing indexes already lead with stream type, stream id and view name and
sort by offset, so the cap needs no new index. (Builder verifies this against
the admin scripts for each database.)

### View factory pass-through (generator)

`IEvDbViewFactory.GetAsync(viewAddress, options, timeProvider, cancellationToken)`
gets the same optional `long? maxOffset = null`, and the generated
`{View}Factory.GetAsync` in `EvDbGenerator.cs` passes it to
`_storageAdapter.GetSnapshotAsync`. `EvDbStreamFactoryBase.GetAsync` keeps
calling it without a cap.

### Typed adapter removal

- Core: delete `IEvDbTypedStorageSnapshotAdapter`,
  `IEvDbTypedSnapshotStorageAdapterFactory` and `EvDbTypedStorageStreamAdapter`.
  Remove the typed constructor, the typed field and the `#if TYPED_STORAGE_ADAPTER`
  block from `EvDbView<TState>`.
- Abstractions: delete `EvDbStoredSnapshotResult<TState>` and, if nothing
  else references it, `EvDbStoredSnapshotData<TState>`. Keep the base records
  (see API changes, item 5).
- Generators: in `ViewGenerator.cs`, drop the generated typed constructors. In
  `EvDbGenerator.cs`, drop the generated factory's typed lookup and branches,
  so the factory always resolves `IEvDbStorageSnapshotAdapter` (keyed per view,
  then per stream, as today).
- DI: remove the commented-out typed registration blocks in the Postgres,
  SQL Server and MongoDB `*StorageAdapterDI.cs` files.
- Tests: delete `Tests/EvDb.IntegrationTests/EF/`, re-accept the verified
  generator snapshots, and update the fakes in `Tests/EvDb.UnitTests/Steps.cs`.

### Tests

- Each adapter (integration, using the existing per-database test setup and
  traits): with snapshots stored at offsets 10, 20 and 30, a cap of 25 returns
  20, a cap of 30 returns 30, a cap of 5 returns Empty, and no cap returns 30.
- Generator: the snapshot tests show the factory passing `maxOffset` through
  and no typed branches.
- Unit: the factory with a cap calls the adapter with that cap. The existing
  `Steps.cs` fakes match the new signature.

### Release

- Set `<VersionIncrement>major</VersionIncrement>` in `Directory.Build.props` in
  the PR, so 6.0.1 becomes 7.0.0.
- CHANGELOG 7.0.0: breaking changes. The typed snapshot adapter is removed,
  `GetSnapshotAsync` / `IEvDbViewFactory.GetAsync` gain `maxOffset`, and
  callers that pass `CancellationToken` by position must name it.

## Before starting

The branch `feature/time-traveling-2026-12-13` is behind `origin/main`
(6.0.0/6.0.1, including `9d0c1de fix(relational): read streams past one
batch`). Bring it up to date with `origin/main` first.

## Left to the builder

The validation location for `maxOffset < 0`, one query template or two, the
index check, and the order of the two goals within the PR. The removal first
keeps the cap diff smaller.
