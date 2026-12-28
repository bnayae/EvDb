# Replay Parity Part 1: Drop Typed Snapshot Adapter, Cap Snapshot Reads: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove `IEvDbTypedStorageSnapshotAdapter` and its decorator. Then give every snapshot read an optional `maxOffset` ("latest snapshot at or before N"), passed from the generated view factory down to all four built-in adapters, released as 7.0.0.

**Architecture:** First a pure deletion: the typed snapshot path goes away from Core, Abstractions, both generators, the DI files and the tests. Then one contract change (`long? maxOffset = null` on `IEvDbStorageSnapshotAdapter.GetSnapshotAsync` and `IEvDbViewFactory.GetAsync`) lands with every implementer compiling. Implementers that don't have the filter yet throw `NotSupportedException` when a cap is passed. Each adapter then gets its real filter behind one shared integration test base class.

**Tech Stack:** .NET 10, C#, Roslyn incremental source generator (`EvDb.SourceGenerator`), xUnit + FakeItEasy + Verify (generator snapshots), Dapper/Npgsql/SqlClient, MongoDB.Driver.

**Spec:** [docs/superpowers/specs/2026-12-28-replay-parity-snapshot-cap-design.md](../specs/2026-12-28-replay-parity-snapshot-cap-design.md). Read its **API changes** section. It is the source of truth for every public signature below.

## Global Constraints

- Release is **7.0.0**: set `<VersionIncrement>major</VersionIncrement>` in `Directory.Build.props` (`origin/main` is at `<Version>6.0.1</Version>`).
- `maxOffset` goes **before** `CancellationToken` in every signature, with default `null`.
- `maxOffset == null` must return exactly what today's read returns: the newest snapshot.
- `maxOffset == N`: the newest snapshot with `offset <= N`, otherwise `EvDbStoredSnapshotResult.Empty` (offset 0).
- `maxOffset < 0`: `ArgumentOutOfRangeException` via `ArgumentOutOfRangeException.ThrowIfNegative`, thrown by the adapter. Every adapter validates, and one shared test covers all of them.
- **Keep** `EvDbStoredSnapshotResultBase` and `EvDbStoredSnapshotDataBase`. Delete only the generic `EvDbStoredSnapshotResult<TState>` and `EvDbStoredSnapshotData<TState>`.
- Follow the repo's existing patterns: `#region` blocks, query templates in each adapter's `QueryProvider`, parameter names in `EvDbStoreNames`, `[Trait("Kind", …)]` / `[Trait("DB", …)]` on integration tests.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. PRs target the fork `bnayae/EvDb`, never upstream.

## Review Focus

1. **A cap equal to a snapshot offset** (cap 30 with a snapshot at 30) must return that snapshot, not the one before it (`<=`, not `<`). The test is in Task 3 (`Cap_AtExactSnapshotOffset_ReturnsIt`).
2. **No snapshots at all, with a cap** must return `Empty` and not throw. On Postgres the reader returns no row. The test is in Task 3 (`Cap_NoSnapshots_ReturnsEmpty`).
3. **Other views and streams must not leak.** A cap on view A must not return view B's or another stream's snapshot when B's offset fits. The test is in Task 3 (`Cap_IgnoresOtherViewsAndStreams`).
4. **The uncapped path must not regress** on Postgres, whose `OnGetSnapshotAsync` override builds its own `NpgsqlCommand`. It must still read the newest snapshot. The test is in Task 3 (`NoCap_ReturnsNewest`), run against Postgres in Task 4.
5. **Positional `CancellationToken` callers** inside the repo would bind to `maxOffset` if the types matched. They don't (`CancellationToken` → `long?` doesn't compile), so the build catches them. Task 2 Step 5 requires a clean build of the whole solution.

---

### Task 0: Bring the branch up to date with `origin/main`

**Files:** none (git only)

- [ ] **Step 1: Merge**

```bash
git fetch origin && git merge origin/main
```
Expected: a clean merge. `origin/main` adds 6.0.0/6.0.1 and `9d0c1de fix(relational): read streams past one batch`. The branch only adds docs.

- [ ] **Step 2: Baseline build and tests**

```bash
dotnet build EvDb.sln -c Debug
dotnet test Tests/EvDb.UnitTests/EvDb.UnitTests.csproj --filter "Category!=Stress" --no-build
dotnet test Tests/EvDb.SourceGenerator.Tests/EvDb.SourceGenerator.Tests.csproj --no-build
```
Expected: build succeeds, and all tests pass. Record any failure that exists before your changes, and don't fix it here.

---

### Task 1: Remove the typed snapshot adapter

**Files:**
- Delete: `EvDb.Core/Store/Interfaces/IEvDbTypedStorageSnapshotAdapter.cs`
- Delete: `EvDb.Core/Store/Interfaces/IEvDbTypedSnapshotStorageAdapterFactory.cs`
- Delete: `EvDb.Core/Store/EvDbTypedStorageStreamAdapter.cs`
- Delete: `Tests/EvDb.IntegrationTests/EF/` (whole folder), `Tests/EvDb.IntegrationTests/Base/StreamEfBaseTests.cs`, and every test class deriving from it (for example `Tests/EvDb.IntegrationTests/Storages/SqlServer/SqlServerEfSimpleTests.cs`). Remove the EF package references from `Tests/EvDb.IntegrationTests/EvDb.IntegrationTests.csproj` if nothing else uses them.
- Modify: `EvDb.Abstractions/Entities/Snapshot/EvDbStoredSnapshotResult.cs`: delete `EvDbStoredSnapshotResult<TState>` (keep the non-generic record).
- Modify: `EvDb.Abstractions/Entities/Snapshot/EvDbStoredSnapshotAddress.cs`: delete `EvDbStoredSnapshotData<TState>`, if `grep` finds no use outside the removed code.
- Modify: `EvDb.Core/View/EvDbView.cs`: remove the `_typedStorageAdapter` field, the typed constructor and the `#if TYPED_STORAGE_ADAPTER … #endif` block.
- Modify: `EvDb.SourceGenerator/Generators/ViewGenerator.cs`: remove the two typed constructors from both the generated `{View}Base` (about lines 145–176) and `{View}` (about lines 262–281).
- Modify: `EvDb.SourceGenerator/Generators/EvDbGenerator.cs`: in the generated `{View}Factory` (about lines 468–556), remove the typed field, the typed lookup and both typed branches. `_storageAdapter` becomes non-nullable: keyed `"{stream}:{view}"`, then `"{stream}"`, as in the spec's diff 3.
- Modify: `Adapters/Store/{Postgres,SqlServer,MongoDB}/…/*StorageAdapterDI.cs`: delete the commented-out typed registration blocks.
- Modify: `Tests/EvDb.SourceGenerator.Tests/*.verified.cs`: re-accept.

**Interfaces:**
- Produces: a generated `{View}Factory` with a single `private readonly IEvDbStorageSnapshotAdapter _storageAdapter;` and one read path. Task 2 edits this same template.

- [ ] **Step 1: Delete and edit the files listed above**

Find the remaining references with:
```bash
grep -rn --include='*.cs' -E "IEvDbTypedStorageSnapshotAdapter|IEvDbTypedSnapshotStorageAdapterFactory|EvDbTypedStorageStreamAdapter|EvDbStoredSnapshotResult<|EvDbStoredSnapshotData<|TYPED_STORAGE_ADAPTER" . | grep -v /obj/ | grep -v /bin/
```
Expected after the edits: matches only in `*.verified.cs` (fixed in Step 3).

- [ ] **Step 2: Build**

Run: `dotnet build EvDb.sln -c Debug`
Expected: build succeeds, with no new warnings about missing symbols.

- [ ] **Step 3: Re-accept generator snapshots**

Run: `dotnet test Tests/EvDb.SourceGenerator.Tests/EvDb.SourceGenerator.Tests.csproj`
Expected: snapshot mismatches only in `*ViewFactory.g.*`, `*View.g.*` and `*ViewBase.g.*`. Accept the `.received.cs` files as `.verified.cs`. Check the diff: it removes typed members only, with no other change. Re-run: PASS.

- [ ] **Step 4: Unit tests**

Run: `dotnet test Tests/EvDb.UnitTests/EvDb.UnitTests.csproj --filter "Category!=Stress" --no-build`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat!: remove the typed snapshot storage adapter

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: Add the `maxOffset` contract and pass it through the generated view factory

**Files:**
- Modify: `EvDb.Abstractions/Interfaces/Storage/IEvDbStorageSnapshotAdapter.cs`: spec, API changes, diff 1. Update the XML doc to describe the `null` / `N` / negative behavior.
- Modify: `EvDb.Abstractions/Interfaces/Views/IEvDbViewFactory.cs`: spec diff 2.
- Modify: `EvDb.SourceGenerator/Generators/EvDbGenerator.cs`: the generated `GetAsync` takes `long? maxOffset` and calls `_storageAdapter.GetSnapshotAsync(viewAddress, maxOffset, cancellationToken)` (spec diff 3).
- Modify: `EvDb.Core/View/EvDbView.cs`: signature only, in `NonStorageSnapshotAdapter`.
- Modify: `EvDb.Core/Stream/EvDbStreamFactoryBase.cs`: if the `viewFactory.GetAsync(viewAddress, Options, TimeProvider, cancellationToken)` call no longer binds, name `cancellationToken:`. No cap here.
- Modify (signature, guard, temporary throw): `Adapters/Store/EvDb.Adapters.Store.EvDbRelational/EvDbRelationalStorageAdapter.cs`, `Adapters/Store/MongoDB/EvDb.Adapters.Store.EvDbMongoDB/EvDbMongoDBStorageAdapter.cs`, `Adapters/Store/Testing/EvDb.Adapters.Store.EvDbTesting/EvDbTestingStorageAdapter.cs`.
- Modify: the fakes in `Tests/EvDb.UnitTests/Steps.cs` (about lines 223–285), `TimeProviderTests.cs` and `EventHeadersTests.cs`, to match the new signature.
- Test: `Tests/EvDb.UnitTests/StreamFactoryTests.cs`.

**Interfaces:**
- Consumes: Task 1's single-path generated factory.
- Produces:
  - `Task<EvDbStoredSnapshotResult> IEvDbStorageSnapshotAdapter.GetSnapshotAsync(EvDbViewAddress viewAddress, long? maxOffset = null, CancellationToken cancellation = default)`
  - `Task<IEvDbViewStore> IEvDbViewFactory.GetAsync(EvDbViewAddress address, JsonSerializerOptions? options, TimeProvider? timeProvider = null, long? maxOffset = null, CancellationToken cancellationToken = default)`
  - Every adapter's `GetSnapshotAsync` starts with `if (maxOffset is long cap) ArgumentOutOfRangeException.ThrowIfNegative(cap);`. Until Tasks 3–5 add the filter, it then does `throw new NotSupportedException("maxOffset: implemented in a later task")` when `maxOffset` is not null. With `null`, behavior is unchanged.

- [ ] **Step 1: Write the failing unit tests** in `StreamFactoryTests.cs`

```csharp
[Fact]
public async Task ViewFactory_GetAsync_PassesMaxOffsetToAdapter()
{
    // Arrange: a faked IEvDbStorageSnapshotAdapter registered as the keyed snapshot adapter
    // for the school stream ("school-records1:students"), and the generated factory for one view.
    // Act: await ((IEvDbViewFactory)viewFactory).GetAsync(viewAddress, null, null, maxOffset: 25);
    A.CallTo(() => snapshotAdapter.GetSnapshotAsync(viewAddress, 25, A<CancellationToken>._))
     .MustHaveHappenedOnceExactly();
}

[Fact]
public async Task StreamFactory_GetAsync_ReadsSnapshotsWithoutCap()
{
    // Act: await factory.GetAsync(streamId);
    A.CallTo(() => snapshotAdapter.GetSnapshotAsync(A<EvDbViewAddress>._, null, A<CancellationToken>._))
     .MustHaveHappened();
}
```
Build the arrangement from the existing `Steps.cs` helpers (`GivenFactoryForStoredStreamWithEvents` and its neighbors). Add a step method if none exposes the snapshot fake.

- [ ] **Step 2: Run them to make sure they fail**

Run: `dotnet test Tests/EvDb.UnitTests/EvDb.UnitTests.csproj --filter "FullyQualifiedName~StreamFactoryTests"`
Expected: compile error (there is no `maxOffset` parameter yet).

- [ ] **Step 3: Apply the contract and generator changes listed under Files**

- [ ] **Step 4: Run the unit tests**

Run: `dotnet test Tests/EvDb.UnitTests/EvDb.UnitTests.csproj --filter "Category!=Stress"`
Expected: PASS, including both new tests.

- [ ] **Step 5: Full build and generator snapshots**

Run: `dotnet build EvDb.sln -c Debug` then `dotnet test Tests/EvDb.SourceGenerator.Tests/EvDb.SourceGenerator.Tests.csproj`
Expected: build succeeds. The snapshots change only in `*ViewFactory.g.*` (the new parameter and argument). Accept them and re-run: PASS.

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "feat!: snapshot reads accept an optional maxOffset

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: Shared cap tests, and the Testing adapter filter

**Files:**
- Create: `Tests/EvDb.IntegrationTests/Base/SnapshotCapBaseTests.cs`
- Create: `Tests/EvDb.IntegrationTests/TestingStore/TestingStoreSnapshotCapTests.cs`
- Modify: `Adapters/Store/Testing/EvDb.Adapters.Store.EvDbTesting/EvDbTestingStorageAdapter.cs` (`GetSnapshotAsync`, about line 142)

**Interfaces:**
- Consumes: Task 2's `GetSnapshotAsync(viewAddress, maxOffset, cancellation)`.
- Produces: `public abstract class SnapshotCapBaseTests : BaseIntegrationTests`, with constructor `(ITestOutputHelper output, StoreType storeType)` → `base(output, storeType)`. Tasks 4–5 derive one class from it per database.

- [ ] **Step 1: Write `SnapshotCapBaseTests`**

Setup, following `StreamSimpleBaseTests`: `services.AddEvDb().AddSchoolStreamFactory(c => c.ChooseStoreAdapter(storeType, TestingStreamStore), StorageContext).DefaultSnapshotConfiguration(c => c.ChooseSnapshotAdapter(storeType, TestingStreamStore))`. Then resolve `sp.GetRequiredKeyedService<IEvDbStorageSnapshotAdapter>("school-records1:students")`. If the key differs, use the one `UsePostgresForEvDbSnapshot` registers (`instance.Address.ToString()`). Store snapshots directly with `new EvDbStoredSnapshotData(viewAddress, offset, storeOffset: offset, state: "{}"u8.ToArray())` at offsets **10, 20, 30** for view `A` of a fresh stream id.

```csharp
[Fact] public async Task NoCap_ReturnsNewest()                  // GetSnapshotAsync(a)            → Offset == 30
[Fact] public async Task Cap_BetweenSnapshots_ReturnsLowerOne()   // (a, maxOffset: 25)            → Offset == 20
[Fact] public async Task Cap_AtExactSnapshotOffset_ReturnsIt()     // (a, maxOffset: 30)            → Offset == 30
[Fact] public async Task Cap_BelowAllSnapshots_ReturnsEmpty()      // (a, maxOffset: 5)             → Offset == 0
[Fact] public async Task Cap_NoSnapshots_ReturnsEmpty()            // other view, (b, maxOffset: 25) → Offset == 0
[Fact] public async Task Cap_IgnoresOtherViewsAndStreams()         // B@22 on same stream, A@24 on another stream; (a, 25) → Offset == 20
[Fact] public async Task Cap_Negative_Throws()                     // (a, maxOffset: -1) → ArgumentOutOfRangeException
```
Also assert `State` matches what was stored for the returned offset (store a distinct JSON per offset, such as `{"o":20}`).

- [ ] **Step 2: Add `TestingStoreSnapshotCapTests`**

`[Trait("Kind", "Integration")] [Trait("DB", "TestingStreamStore")]`, deriving from `SnapshotCapBaseTests` with `StoreType.Testing`.

- [ ] **Step 3: Run them to make sure they fail**

Run: `dotnet test Tests/EvDb.IntegrationTests/EvDb.IntegrationTests.csproj --filter "FullyQualifiedName~TestingStoreSnapshotCapTests"`
Expected: `NoCap_ReturnsNewest` and `Cap_Negative_Throws` pass. Every other test passes a cap, so it fails with `NotSupportedException`.

- [ ] **Step 4: Implement the Testing filter**

Replace the temporary throw: take the last entry of `storedSnapshot` whose `Offset <= cap`, or `Empty` if none (the list is in insertion order).

- [ ] **Step 5: Run the tests**

Same command. Expected: all 7 PASS.

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "feat: Testing adapter caps snapshot reads; shared cap tests

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: Relational filter (Postgres and SQL Server)

**Files:**
- Modify: `Adapters/Store/EvDb.Adapters.Store.EvDbRelational/EvDbSnapshotAdapterQueryTemplates.cs`: add `public string GetSnapshotAtOrBefore { get; init; }`.
- Modify: `Adapters/Store/EvDb.Adapters.Store.Abstractions/EvDbStoreNames.cs`: add `MaxOffset` to the **Parameters** `Snapshot` class (next to the existing parameter names, value `"MaxOffset"`).
- Modify: `Adapters/Store/Postgres/EvDb.Adapters.Store.EvDbPostgres/QueryProvider.cs` and `Adapters/Store/SqlServer/EvDb.Adapters.Store.EvDbSqlServer/QueryProvider.cs`, in `CreateSnapshotQueries`: `GetSnapshotAtOrBefore` is `GetSnapshot` plus `AND {offset column} <= {Parameters.Snapshot.MaxOffset}` before the `ORDER BY`.
- Modify: `EvDbRelationalStorageAdapter.cs`: `GetSnapshotAsync` picks `GetSnapshotAtOrBefore` when `maxOffset` is set. `protected virtual OnGetSnapshotAsync(EvDbViewAddress viewAddress, long? maxOffset, DbConnection conn, string query, CancellationToken cancellation)` passes `new { viewAddress.StreamType, viewAddress.StreamId, viewAddress.ViewName, MaxOffset = maxOffset }` to Dapper.
- Modify: `Adapters/Store/Postgres/EvDb.Adapters.Store.EvDbPostgres/EvDbPostgresStorageAdapter.cs` (override, about line 220): same new parameter. Add `command.Parameters.AddWithValue("MaxOffset", NpgsqlDbType.Bigint, cap)` only when `maxOffset` is set.
- Modify: the SQL Server adapter, only if it overrides `OnGetSnapshotAsync` (check `EvDbSqlServerStorageAdapter.cs`).
- Create: `Tests/EvDb.IntegrationTests/Storages/Postgres/PostgresSnapshotCapTests.cs` with `[Trait("Kind","Integration")] [Trait("DB","Postgres")]`, and `Tests/EvDb.IntegrationTests/Storages/SqlServer/SqlServerSnapshotCapTests.cs` with `[Trait("DB","SqlServer")]`, both deriving from `SnapshotCapBaseTests`.

**Interfaces:**
- Consumes: `SnapshotCapBaseTests` (Task 3), `GetSnapshotAsync(…, long? maxOffset, …)` (Task 2).
- Produces: `EvDbSnapshotAdapterQueryTemplates.GetSnapshotAtOrBefore`, `OnGetSnapshotAsync(viewAddress, maxOffset, conn, query, cancellation)` (protected, virtual).

- [ ] **Step 1: Add the two test classes.** Start the databases with `docker/` compose, as CI does.

- [ ] **Step 2: Run them to make sure they fail**

Run: `dotnet test Tests/EvDb.IntegrationTests/EvDb.IntegrationTests.csproj --filter "FullyQualifiedName~SnapshotCapTests&(DB=Postgres|DB=SqlServer)"`
Expected: `NoCap_ReturnsNewest` and `Cap_Negative_Throws` pass. The other 5 fail with `NotSupportedException`.

- [ ] **Step 3: Implement the template, parameter and adapter changes listed under Files**

- [ ] **Step 4: Run the tests**

Same command. Expected: 14 PASS (7 per database).

- [ ] **Step 5: Check the index and regressions**

Read the snapshot index in `Adapters/Store/Postgres/EvDb.Adapters.Store.EvDbPostgresAdmin/Scripting/Scripts.cs` and `…SqlServerAdmin/Scripting/Scripts.cs`. It must cover `(stream_type, stream_id, view_name, offset)`. If it doesn't, stop and report; don't add an index in this task.
Run: `dotnet test Tests/EvDb.IntegrationTests/EvDb.IntegrationTests.csproj --filter "DB=Postgres&Kind!=Integration:stress"` and the same with `DB=SqlServer`. Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "feat: Postgres and SQL Server cap snapshot reads at an offset

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: MongoDB filter

**Files:**
- Modify: `Adapters/Store/MongoDB/EvDb.Adapters.Store.EvDbMongoDB/QueryProvider.cs`: add `public static FilterDefinition<BsonDocument> ToBsonFilter(this EvDbViewAddress address, long maxOffset)`. It returns the existing view-address filter `And` `Lte(Fields.Snapshot.Offset, maxOffset)`.
- Modify: `EvDbMongoDBStorageAdapter.cs` (`GetSnapshotAsync`, about line 395): use the capped filter when `maxOffset` is set. Keep the existing sort (`SortSnapshots`, newest first) and `FirstOrDefaultAsync`.
- Create: `Tests/EvDb.IntegrationTests/Storages/MongoDB/MongoDBSnapshotCapTests.cs` with `[Trait("Kind","Integration")] [Trait("DB","MongoDB")]`, deriving from `SnapshotCapBaseTests`.

**Interfaces:**
- Consumes: `SnapshotCapBaseTests` (Task 3).
- Produces: `QueryProvider.ToBsonFilter(EvDbViewAddress, long)`.

- [ ] **Step 1: Add the test class**
- [ ] **Step 2: Run it to make sure it fails.** Use `--filter "FullyQualifiedName~MongoDBSnapshotCapTests"`. Expected: the capped cases fail with `NotSupportedException`.
- [ ] **Step 3: Implement the filter**
- [ ] **Step 4: Run the tests.** Expected: 7 PASS. Then run `--filter "DB=MongoDB&Kind!=Integration:stress"`. Expected: PASS. Check that the snapshot index in the MongoDB admin setup covers the sort fields, as in Task 4 Step 5.
- [ ] **Step 5: Commit** with the message `feat: MongoDB caps snapshot reads at an offset` and the trailer.

---

### Task 6: Remove the temporary throw, release 7.0.0

**Files:**
- Modify: `Directory.Build.props`: `<VersionIncrement>major</VersionIncrement>`.
- Modify: `CHANGELOG.md`: add a `7.0.0` section above `6.0.1`, in the file's existing heading style, under **Breaking changes**:
  - The typed snapshot storage adapter is removed (`IEvDbTypedStorageSnapshotAdapter`, `IEvDbTypedSnapshotStorageAdapterFactory`, `EvDbTypedStorageStreamAdapter`, `EvDbStoredSnapshotResult<TState>`, `EvDbStoredSnapshotData<TState>`), and so are the generated views' typed constructors.
  - `IEvDbStorageSnapshotAdapter.GetSnapshotAsync` and `IEvDbViewFactory.GetAsync` gain `long? maxOffset = null` before the `CancellationToken`. Callers that pass the token by position must name it. Custom adapters must implement the cap.
- Modify: the package release notes, if the repo keeps them per package (see `5e40d14 docs: sync changelog and package release notes` for where they live).

- [ ] **Step 1: Make sure the temporary throw is gone everywhere**

Run: `grep -rn "implemented in a later task" --include='*.cs' .`
Expected: no matches.

- [ ] **Step 2: Version and changelog edits**

- [ ] **Step 3: Full verification**

```bash
dotnet build EvDb.sln -c Release
dotnet test Tests/EvDb.UnitTests/EvDb.UnitTests.csproj -c Release --filter "Category!=Stress" --no-build
dotnet test Tests/EvDb.SourceGenerator.Tests/EvDb.SourceGenerator.Tests.csproj -c Release --no-build
dotnet test Tests/EvDb.IntegrationTests/EvDb.IntegrationTests.csproj -c Release --filter "FullyQualifiedName~SnapshotCapTests" --no-build
```
Expected: all PASS (28 cap tests: 7 × 4 classes: Testing, Postgres, SQL Server, MongoDB).

- [ ] **Step 4: Commit** with the message `chore: 7.0.0 major bump and changelog` and the trailer.
