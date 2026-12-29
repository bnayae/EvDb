# Time Travel Part 2: Read-Only Stream: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Each generated stream factory gets
`GetTimeTravelAsync(streamId, startingOffset, options)`, which returns an
`IAsyncEnumerable` of steps (event, typed views after it, stored messages). It
reads in batches behind the scenes, never writes, and is backed by one shared
Core loop and one new message read per adapter.

**Architecture:**

- Small fixes come first: the Testing adapter's offset bug, and moving
  `DelayWhenEmptyAsync` to where Core can call it.
- Then one contract change. `IEvDbStorageStreamAdapter.GetMessagesAsync`
  lands with every adapter still compiling, as stubs that throw
  `NotSupportedException`, the same way as part 1.
- Each adapter then gets its real query, checked by one shared base test.
- The generator emits the shard list and the typed wrapper, over a `protected`
  Core method.
- That Core method (the batch loop) is test-driven with fakes, then run end to
  end on all four adapters.

**Tech Stack:** .NET 10, C#, Roslyn incremental generator (`EvDb.SourceGenerator`), xUnit, FakeItEasy, Verify, Dapper/Npgsql/SqlClient, MongoDB.Driver.

**Spec:** [docs/superpowers/specs/2026-12-28-time-travel-read-only-stream-design.md](../specs/2026-12-28-time-travel-read-only-stream-design.md). Its **Design** and **Conventions to follow** sections are the source of truth for every signature and name below.

## Global Constraints

- **Release:** ships in **7.0.0** with part 1. `Directory.Build.props` already says major, so add to the existing `## [7.0.0] - Unreleased` changelog section.
- **Public signatures,** exactly as in the spec:
  - `EvDbTimeTravelStep<TViews>(EvDbEvent Event, TViews Views, IImmutableList<EvDbMessage> Messages)`
  - `EvDbTimeTravelOptions { BatchSize = 100, SelectedViews = [], Fetch = CompleteIfEmpty }`
  - `GetMessagesAsync(EvDbShardName shard, EvDbStreamAddress address, long fromOffset, long toOffset, CancellationToken cancellation = default)`
  - the generated `GetTimeTravelAsync<TId>(TId streamId, long startingOffset, EvDbTimeTravelOptions? options = null, CancellationToken cancellationToken = default) where TId : notnull`
- **The Core Time Travel method is `protected`** (owner decision).
- **A shard with no table or collection returns empty messages on every adapter** (owner decision). It never throws for that reason.
- **Nothing is written** during a Time Travel: no events, snapshots or outbox rows.
- **Offsets start at 1.** `startingOffset < 1` or `BatchSize < 1` throws `ArgumentOutOfRangeException`. An unknown selected view throws `ArgumentException`. "Offset N not found in stream {type}/{id}" throws `ArgumentOutOfRangeException`, but only with `CompleteWhenEmpty`.
- **Conventions:**
  - `readonly record struct`, one type per file;
  - `cancellation` in adapters, `cancellationToken` in factories;
  - adapters implement interface members explicitly;
  - `#region` around every member;
  - `[EnumeratorCancellation]`;
  - `LogQuery` before adapter queries, and `[LoggerMessage]` in Core;
  - existing odd names stay as they are (`ToOtelTagsToOtelTags`).
- **New members on `EvDbStreamFactoryBase<T>` are non-abstract,** because hand-written subclasses exist.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. **PRs** target the fork `bnayae/EvDb`, never upstream.

## Review Focus

1. **A snapshot exactly at the Starting Offset** must still produce the first step. Fold start = `min(lowest StoreOffset + 1, startingOffset)`. Test: Task 8, `TimeTravel_SnapshotAtStartingOffset_YieldsFirstStep`.
2. **A Starting Offset on a batch boundary** (100, 101 with `BatchSize` 100) must give no missing and no repeated steps. Test: Task 8, `TimeTravel_StartingOffsetOnBatchBoundary_NoGapNoDuplicate`.
3. **A caller who stops early** (`break` or `Take(3)`) must leave no open connection or reader behind. A second query on the same adapter must then succeed. Test: Task 9, `TimeTravel_StopEarly_ThenQueryAgain_Succeeds` (on Postgres and SQL Server).
4. **A stream with no outbox** (`OutboxShards` empty) must never call `GetMessagesAsync`, and its steps have empty `Messages`. Test: Task 8, `TimeTravel_NoOutbox_DoesNotReadMessages`.
5. **Cancelling during `ContinueWhenEmpty` polling** must end the enumeration quietly, without an exception, like the outbox reads (`SwallowCancellationAsync`). Test: Task 8, `TimeTravel_ContinueWhenEmpty_CancelEndsQuietly`.

---

### Task 0: Baseline, and mark the spec approved

**Files:** Modify: `docs/superpowers/specs/2026-12-28-time-travel-read-only-stream-design.md` (status line only)

- [ ] **Step 1:** Change the status line to `> **Status: Approved.** …`.
- [ ] **Step 2:** Run `dotnet build EvDb.sln`.
  Expected: Build succeeded, 0 errors.
- [ ] **Step 3:** Run `dotnet test Tests/EvDb.UnitTests` and `dotnet test Tests/EvDb.SourceGenerator.Tests`.
  Expected: all pass (unit 77 passed, 4 skipped; generator 30/30). Write the counts down as the baseline.
- [ ] **Step 4:** Commit with `docs: approve Time Travel part 2 design`.

### Task 1: Testing adapter reads events from the cursor inclusively (bug that predates this work)

**Files:**
- Modify: `Adapters/Store/Testing/EvDb.Adapters.Store.EvDbTesting/EvDbTestingStorageAdapter.cs:45-46`
- Test: `Tests/EvDb.IntegrationTests/TestingStore/TestingStoreGetEventsTests.cs` (new)

- [ ] **Step 1: Write the failing test** `GetEventsAsync_FromCursor_IncludesCursorOffset`, with `[Trait("Kind","Integration")]` and `[Trait("DB","TestingStreamStore")]`.
  - Store a School stream with 3 events (offsets 1–3).
  - Read `GetEventsAsync(new EvDbStreamCursor(address, 2))`.
  - Assert the offsets are `[2, 3]`.
- [ ] **Step 2:** Run `dotnet test Tests/EvDb.IntegrationTests --filter "FullyQualifiedName~TestingStoreGetEventsTests"`.
  Expected: FAIL, actual `[3]`.
- [ ] **Step 3:** Change the filter to `SkipWhile(e => e.StreamCursor.Offset < streamCursor.Offset)`.
- [ ] **Step 4:** Run the same test, then `--filter "DB=TestingStreamStore"`.
  Expected: PASS, and the Testing suite is green (21+ passed).
- [ ] **Step 5:** Commit with `fix: Testing adapter reads events from the cursor offset inclusively`. Add a `Fixed` line to the 7.0.0 changelog.

### Task 2: Move `DelayWhenEmptyAsync` where Core can use it

**Files:**
- Create: `EvDb.Abstractions/Extensions/EvDbContinuousFetchOptionsExtensions.cs`, a `public static class`, namespace `EvDb.Core`
- Modify: `Adapters/Store/EvDb.Adapters.Store.Abstractions/EvDbAdapterInternalExtensions.cs` (remove the method; keep `GetEvDbStorageContextFallback`)
- Modify: call sites in the Relational and MongoDB adapters, only if a `using` is needed

This is a refactor. The behaviour is unchanged and is covered by the existing ChangeStream tests.

- [ ] **Step 1:** Move the method as-is: same signature, same body, same `#region`.
- [ ] **Step 2:** Run `dotnet build EvDb.sln`.
  Expected: 0 errors.
- [ ] **Step 3:** Run `dotnet test Tests/EvDb.IntegrationTests --filter "FullyQualifiedName~ChangeStream&DB=Postgres"`.
  Expected: same pass count as before the move.
- [ ] **Step 4:** Commit with `refactor: move DelayWhenEmptyAsync to EvDb.Abstractions`.

### Task 3: Contract: new Time Travel types and `GetMessagesAsync`

**Files:**
- Create: `EvDb.Abstractions/TimeTravel/EvDbTimeTravelStep.cs` and `EvDb.Abstractions/TimeTravel/EvDbTimeTravelOptions.cs`, namespace `EvDb.Core`, as in the spec
- Modify: `EvDb.Abstractions/Interfaces/Storage/IEvDbStorageStreamAdapter.cs`, adding `GetMessagesAsync` with the spec's XML docs
- Modify: the Relational base, MongoDB and Testing adapters, adding explicit stubs that throw `NotSupportedException("GetMessagesAsync")` inside an `async IAsyncEnumerable` iterator
- Test: `Tests/EvDb.UnitTests/TimeTravelOptionsTests.cs` (new)

**Interfaces:**
- Produces: `EvDbTimeTravelStep<TViews>`, `EvDbTimeTravelOptions` (`Default`, `BatchSize`, `SelectedViews`, `Fetch`), and `IEvDbStorageStreamAdapter.GetMessagesAsync`, all as in Global Constraints.

- [ ] **Step 1: Write the failing test** `Options_Default_Values`:
  - `BatchSize == 100`;
  - `SelectedViews.Count == 0`;
  - `Fetch.CompleteWhenEmpty == true`;
  - `new EvDbTimeTravelOptions()` equals `EvDbTimeTravelOptions.Default` by these values.
- [ ] **Step 2:** Run `dotnet test Tests/EvDb.UnitTests --filter TimeTravelOptionsTests`.
  Expected: compile FAIL (type missing).
- [ ] **Step 3:** Add the two types, the interface method and the stubs.
- [ ] **Step 4:** Run `dotnet build EvDb.sln`, then the unit test project.
  Expected: 0 errors, and baseline plus 1 tests pass. FakeItEasy fakes pick up the new member on their own.
- [ ] **Step 5:** Commit with `feat!: storage stream adapter reads a stream's messages by offset range`.

### Task 4: Testing adapter `GetMessagesAsync`, plus shared base tests

**Files:**
- Create: `Tests/EvDb.IntegrationTests/Base/StreamMessagesBaseTests.cs`, an abstract class on `BaseIntegrationTests` with ctor `(ITestOutputHelper output, StoreType storeType)` and `public virtual async Task` facts
- Create: `Tests/EvDb.IntegrationTests/TestingStore/TestingStoreStreamMessagesTests.cs`
- Modify: `EvDbTestingStorageAdapter.cs`, replacing the stub

**Interfaces:**
- Consumes: `GetMessagesAsync` from Task 3.
- Produces: the base tests that Tasks 5 and 6 subclass.

- [ ] **Step 1: Write the failing base tests.** The fixture is a stored School stream with grades whose outbox writes messages to at least two shards (`OutboxShards.Messaging`, `MessagingVip`), plus a second stream of the same type.
  - `GetMessages_InclusiveRange_ReturnsOnlyThoseOffsets`: every returned `Offset` is in `[from, to]`, both ends are present, and the order is by offset.
  - `GetMessages_IgnoresOtherStreams`: no record has the second stream's id.
  - `GetMessages_OneShardOnly`: reading `Messaging` returns no message that was stored only to `MessagingVip`.
  - `GetMessages_ShardNeverMigrated_ReturnsEmpty`: a shard name not created by `BaseIntegrationTests` (`"never_migrated"`) returns 0 records and does not throw.
  - `GetMessages_FromGreaterThanTo_ReturnsEmpty`.
- [ ] **Step 2:** Run `dotnet test Tests/EvDb.IntegrationTests --filter "FullyQualifiedName~TestingStoreStreamMessagesTests"`.
  Expected: FAIL with `NotSupportedException`.
- [ ] **Step 3:** Implement the method:
  - filter `storedStream.Messages` by shard, offset range and stream;
  - order by offset;
  - convert to `EvDbMessageRecord`;
  - return empty for an unknown stream or shard.
- [ ] **Step 4:** Run the same filter, then `--filter "DB=TestingStreamStore"`.
  Expected: 5/5 pass, and the Testing suite is green.
- [ ] **Step 5:** Commit with `feat: Testing adapter reads a stream's messages; shared base tests`.

### Task 5: Postgres and SQL Server `GetMessagesAsync`

**Files:**
- Modify: `Adapters/Store/EvDb.Adapters.Store.EvDbRelational/EvDbStreamAdapterQueryTemplates.cs`, adding `GetMessagesOfStream`
- Modify: `Adapters/Store/Postgres/EvDb.Adapters.Store.EvDbPostgres/QueryProvider.cs` and `Adapters/Store/SqlServer/EvDb.Adapters.Store.EvDbSqlServer/QueryProvider.cs`. The query is `WHERE stream_type = @StreamType AND stream_id = @StreamId AND offset BETWEEN @FromOffset AND @ToOffset ORDER BY offset`, with `{0}` as the shard after the table prefix, like `GetMessages`. It has no stored-at trim guard and no duplicate check.
- Modify: `Adapters/Store/EvDb.Adapters.Store.Abstractions/EvDbStoreNames.cs`, adding `Parameters.Message.FromOffset` and `ToOffset`
- Modify: `EvDbRelationalStorageAdapter.cs`:
  - the real `GetMessagesAsync`: `LogQuery`, `InitAsync`, `ExecuteReaderAsync`, `ParseMessage`;
  - a new `protected abstract bool IsUndefinedTableException(Exception exception)`, next to `IsOccException`. When it returns true, the method yields nothing.
- Modify: `EvDbPostgresStorageAdapter.cs` (`PostgresErrorCodes.UndefinedTable`) and `EvDbSqlServerStorageAdapter.cs` (`SqlException.Number == 208`)
- Create: `Tests/EvDb.IntegrationTests/Storages/Postgres/PostgresStreamMessagesTests.cs` and `Storages/SqlServer/SqlServerStreamMessagesTests.cs`

- [ ] **Step 1:** Add the two test subclasses with `DB=Postgres` and `DB=SqlServer` traits.
- [ ] **Step 2:** Run `dotnet test Tests/EvDb.IntegrationTests --filter "FullyQualifiedName~StreamMessagesTests&(DB=Postgres|DB=SqlServer)"`.
  Expected: 10 FAIL (`NotSupportedException`).
- [ ] **Step 3:** Implement as listed above.
  - Catch the undefined-table error only around opening the reader. You cannot `yield` inside a `catch`, so set a flag and `yield break`.
- [ ] **Step 4:** Run the same filter, then `--filter "DB=Postgres"` and `--filter "DB=SqlServer"`.
  Expected: 10/10, and both suites green.
- [ ] **Step 5:** Commit with `feat: Postgres and SQL Server read a stream's messages by offset range`.

### Task 6: MongoDB `GetMessagesAsync`

**Files:**
- Modify: `Adapters/Store/MongoDB/EvDb.Adapters.Store.EvDbMongoDB/QueryProvider.cs`, adding `ToBsonFilter(this EvDbStreamAddress address, long fromOffset, long toOffset)` (StreamType Eq, StreamId Eq, Offset Gte/Lte) and a sort by offset
- Modify: `EvDbMongoDBStorageAdapter.cs`. Get the collection for the shard the same way the outbox read does; a missing collection yields empty.
- Create: `Tests/EvDb.IntegrationTests/Storages/MongoDB/MongoDBStreamMessagesTests.cs`

- [ ] **Step 1:** Add the subclass with the `DB=MongoDB` trait.
- [ ] **Step 2:** Run `--filter "FullyQualifiedName~MongoDBStreamMessagesTests"`.
  Expected: 5 FAIL.
- [ ] **Step 3:** Implement. It must not create a collection for an unknown shard: check that it exists, or use the collection without the create-if-missing path.
- [ ] **Step 4:** Run the same filter, then `--filter "DB=MongoDB"`.
  Expected: 5/5, and the suite green.
- [ ] **Step 5:** Commit with `feat: MongoDB reads a stream's messages by offset range`.

### Task 7: Generator: shard list, `OutboxShards`, typed `GetTimeTravelAsync`

**Files:**
- Modify: `EvDb.Core/Stream/EvDbStreamFactoryBase.cs`, adding:
  - `protected virtual IImmutableList<EvDbShardName> OutboxShards => ImmutableList<EvDbShardName>.Empty;`
  - `protected IAsyncEnumerable<EvDbTimeTravelStep<IImmutableList<IEvDbViewStore>>> GetTimeTravelCoreAsync(string streamId, long startingOffset, EvDbTimeTravelOptions options, CancellationToken cancellationToken)`. For now its body throws `NotImplementedException`; Task 8 fills it in.
- Modify: `EvDb.SourceGenerator/Generators/EvDbOutboxGenerator.cs`. Emit `public static readonly IImmutableList<EvDbShardName> ALL_SHARDS` on `{Outbox}Base`, holding `DEFAULT_SHARD_NAME` plus each `Shards` member's name, with no duplicates.
- Modify: `EvDb.SourceGenerator/Generators/EvDbGenerator.cs`:
  - the factory interface gets the typed `GetTimeTravelAsync`;
  - the factory class gets `OutboxShards => {Outbox}.ALL_SHARDS`, only when `TOutbox` is a generated outbox;
  - the factory class gets a typed wrapper. It converts the id with `streamId.ToString()!`, uses `options ?? EvDbTimeTravelOptions.Default`, builds one `new {Stream}Views(step.Views)` and reuses it, and maps each step.
- Test: `Tests/EvDb.SourceGenerator.Tests`, re-accepting the verified snapshots, plus a new test for an outbox with shards (`ALL_SHARDS` and the override)

**Interfaces:**
- Consumes: the types from Task 3.
- Produces: `GetTimeTravelCoreAsync` and `OutboxShards`, used by Task 8.

- [ ] **Step 1:** Add generator test `Outbox_WithShards_EmitsAllShards`. It asserts that the generated source has `ALL_SHARDS` holding the default and each shard name, and that the factory overrides `OutboxShards`. Add a snapshot for the factory `GetTimeTravelAsync`.
- [ ] **Step 2:** Run `dotnet test Tests/EvDb.SourceGenerator.Tests`.
  Expected: the new test FAILs, and the snapshots show the diff.
- [ ] **Step 3:** Implement the generator changes and the Core members.
- [ ] **Step 4:** Run the generator tests, then accept by renaming `*.received.cs` to `*.verified.cs`. Review the snapshot diff first: it may only add the members above. Then run `dotnet build EvDb.sln`.
  Expected: all green, 0 errors, and no `TimeProvider.System` in the generated code.
- [ ] **Step 5:** Commit with `feat: generated stream factories expose GetTimeTravelAsync and their outbox shards`.

### Task 8: Core Time Travel loop

**Files:**
- Modify: `EvDb.Core/Stream/EvDbStreamFactoryBase.cs`, filling in `GetTimeTravelCoreAsync` as an `async` iterator with `[EnumeratorCancellation]`. Follow the spec's **Core loop** steps 1–5.
  - Activity `EvDb.Factory.TimeTravel`, with a child `EvDb.Factory.TimeTravel.Batch` for each batch.
  - `TAG_SHARD_NAME` on each message read.
  - Messages for an event are ordered by `OutboxShards` order, then storage order, each with `ShardName` set.
  - At the head, use `options.Fetch.DelayWhenEmptyAsync` (moved in Task 2).
- Modify: `EvDb.Core/Logs.cs`, adding `[LoggerMessage]` entries if any are needed.
- Modify: `Tests/EvDb.UnitTests/Steps.cs`, adding a helper `GivenFactoryForTimeTravel(int eventCount, IEnumerable<long> snapshotOffsets, …)`. It fakes `GetEventsAsync`, which honours the cursor offset inclusively, and `GetMessagesAsync` for each shard.
- Test: `Tests/EvDb.UnitTests/TimeTravelTests.cs` (new, `Kind=UnitTest`)

**Interfaces:**
- Consumes: `GetTimeTravelCoreAsync` and `OutboxShards` (Task 7), `DelayWhenEmptyAsync` (Task 2), `IEvDbViewFactory.GetAsync(..., maxOffset)` (part 1).

- [ ] **Step 1: Write the failing tests.** All of them go through the generated `IEvDbSchoolStreamFactory.GetTimeTravelAsync`.
  - `TimeTravel_YieldsOneStepPerEventFromStartingOffset`: 10 events, start 4, offsets `[4..10]`.
  - `TimeTravel_BatchBoundaries`, a theory over 99, 100, 101 and 250 events with `BatchSize` 100. All offsets appear once, and `GetEventsAsync` is called `ceil(n/100)` or `ceil(n/100)+1` times.
  - `TimeTravel_StartingOffsetOnBatchBoundary_NoGapNoDuplicate` (start 100 and start 101).
  - `TimeTravel_SnapshotAtStartingOffset_YieldsFirstStep`.
  - `TimeTravel_FoldsFromBaseSnapshot`. The snapshot is at 5 and start is 8. `GetEventsAsync` is first called with cursor 6. The view state at step 8 equals the state of a full fold.
  - `TimeTravel_ReadsSnapshotsCappedAtStartingOffset`: `GetSnapshotAsync` is called with `maxOffset == startingOffset`.
  - `TimeTravel_SelectedViews_OnlySelectedAreFolded`, and `TimeTravel_UnknownSelectedView_Throws` (`ArgumentException`).
  - `TimeTravel_StartingOffsetBelowOne_Throws`, and `TimeTravel_BatchSizeBelowOne_Throws` (`ArgumentOutOfRangeException`).
  - `TimeTravel_OffsetNotFound_Throws`: 3 events, start 10, `ArgumentOutOfRangeException`, and the message contains `"Offset 10 not found"`.
  - `TimeTravel_MessagesGroupedByOffsetAcrossShards`: each step's `Messages` holds only its own offset, from both shards, and `ShardName` is set.
  - `TimeTravel_NoOutbox_DoesNotReadMessages`. Use a stream factory without an outbox from `EvDb.Scenes`. If none exists, declare a minimal `[EvDbStreamFactory<TEvents>]` without an outbox in `Tests/EvDb.UnitTests`. `GetMessagesAsync` `MustNotHaveHappened`.
  - `TimeTravel_ContinueWhenEmpty_PicksUpLaterEvent`: the fake returns 2 events, then a third on the next poll. The test takes 3 steps.
  - `TimeTravel_ContinueWhenEmpty_CancelEndsQuietly`: cancel after the head, and the enumeration completes without an exception.
  - `TimeTravel_NeverStores`: `StoreStreamAsync` and `StoreSnapshotAsync` `MustNotHaveHappened`.
- [ ] **Step 2:** Run `dotnet test Tests/EvDb.UnitTests --filter TimeTravelTests`.
  Expected: FAIL (`NotImplementedException`).
- [ ] **Step 3:** Implement the loop.
- [ ] **Step 4:** Run the same filter, then the whole unit project.
  Expected: all `TimeTravelTests` pass, and the rest stays at baseline.
- [ ] **Step 5:** Commit with `feat: Core Time Travel loop: batches, base snapshots, stored messages, polling`.

### Task 9: End-to-end Time Travel on every adapter

**Files:**
- Create: `Tests/EvDb.IntegrationTests/Base/TimeTravelBaseTests.cs`, an abstract class
- Create: `Storages/Postgres/PostgresTimeTravelTests.cs`, `Storages/SqlServer/SqlServerTimeTravelTests.cs`, `Storages/MongoDB/MongoDBTimeTravelTests.cs`, `TestingStore/TestingStoreTimeTravelTests.cs`

- [ ] **Step 1: Write the tests.** The fixture stores a School stream with 250 grade events through the real factory and stream, with a snapshot strategy that stores snapshots, and with outbox messages in several shards.
  - `TimeTravel_FromMiddle_MatchesStoredHistory`. Start 120 and read to the end. There are 131 steps. Every step's `Messages` equals what `GetMessagesAsync` returns for that offset across `ALL_SHARDS`. The last step's views equal those from `factory.GetAsync(id)`.
  - `TimeTravel_StopEarly_ThenQueryAgain_Succeeds`: `Take(3)`, then `factory.GetAsync(id)` succeeds.
  - `TimeTravel_WritesNothing`: the event count, snapshot count and outbox count are the same before and after.
- [ ] **Step 2:** Run `dotnet test Tests/EvDb.IntegrationTests --filter "FullyQualifiedName~TimeTravelTests"`.
  Expected: 12/12 pass.
  - These tests cover code that already exists, so they are not red first.
  - If one fails, that is a real defect. Use superpowers:systematic-debugging; do not change the test.
- [ ] **Step 3:** Run `--filter "Kind=Integration&(DB=Postgres|DB=SqlServer|DB=MongoDB|DB=TestingStreamStore)"`.
  Expected: everything green.
- [ ] **Step 4:** Commit with `test: end-to-end Time Travel on all adapters`.

### Task 10: Changelog and docs

**Files:**
- Modify: `CHANGELOG.md`, under `## [7.0.0] - Unreleased`:
  - **Added:** Time Travel `GetTimeTravelAsync`.
  - **Breaking:** `IEvDbStorageStreamAdapter.GetMessagesAsync` (custom adapters must implement it).
  - **Fixed:** the Testing adapter's cursor offset (already added in Task 1).
- Modify: `Directory.Build.props`, adding a line to the 7.0.0 `PackageReleaseNotes`.
- Modify: `GLOSSARY.md`, only if a term changed (none expected).

- [ ] **Step 1:** Write the entries.
- [ ] **Step 2:** Run `dotnet build EvDb.sln -c Release`.
  Expected: 0 errors, and no new warnings in the touched files.
- [ ] **Step 3:** Commit with `docs: changelog for Time Travel read-only stream`.
