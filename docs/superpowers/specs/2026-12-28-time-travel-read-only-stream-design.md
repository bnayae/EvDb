# Time Travel, part 2: read-only stream

> **Status: Approved.** Part 2 of eventualize-js parity for Time Travel.
> Part 1 (snapshot reads capped at an offset) is
> [2026-12-28-replay-parity-snapshot-cap-design.md](2026-12-28-replay-parity-snapshot-cap-design.md), PR #15.
> Terms follow [GLOSSARY.md](../../../GLOSSARY.md). Ships in 7.0.0 with part 1.

## Intent

A developer, and later the viewer and agents, needs to walk through one stream
from a **Starting Offset** and see, for each event, what the stream looked like
right after it: the event, the **Selected Views**, and the outbox messages that
were stored with that event. It never writes.

eventualize-js has this as `goToOffset` returning `IEvDbReadOnlyStream`. EvDb
reaches parity **where it makes sense**, in EvDb's own idioms:

- the existing continuous async stream concept (`IAsyncEnumerable` plus
  `EvDbContinuousFetchOptions`, as in `IEvDbChangeStream`);
- the source generator for typed surfaces;
- thin storage-adapter methods, with the logic written once in Core.

The owner asked that the new code follow the repo's existing patterns closely;
see [Conventions](#conventions-to-follow).

## Goals

- A generated, typed entry point on each stream factory. It returns the Time
  Travel as an `IAsyncEnumerable` of steps, one per event, from the Starting
  Offset onward.
- Each step exposes three things:
  - **Event**;
  - typed **Views** (`{Stream}Views`) after that event;
  - **Messages** stored for that event.
- Storage is read in **Batches** of 100 by default. The caller never sees
  batches. When the last event of a batch has been handed out, Core reads the
  next batch behind the scenes.
- At the head, the caller chooses to end the enumeration or to keep polling for
  new events. The choice uses the existing `EvDbContinuousFetchOptions`.
- Views start from each view's **Base Snapshot** (part 1's capped read) and are
  folded in memory.
- Messages are **read from storage**, not computed again.
- All shared logic lives once in Core: batching, polling, folding, grouping
  messages, errors and tracing. Each adapter adds one query.

## Non-goals

- Locating by time, event type or payload (`goToTime`, Locate). That comes later.
- Going backward. eventualize-js does not do this either.
- Diff, the viewer backend, the React component, MCP.
- Messages removed by a retention policy outside the library. The step simply
  has fewer or no messages.
- More than one consumer of one enumeration at a time.
- New meters. Tracing gets activities only.
- Moving the polling loops that are already duplicated inside the adapters'
  `GetEventsAsync` and outbox reads into Core. That would be a worthwhile DRY
  cleanup, but it is separate work.

## Anti-goals

Any of these would make it a failure, even if it works:

- Anything is written: events, snapshots or outbox. Snapshot strategies must not
  run.
- The batch loop, polling or folding is repeated in each adapter.
- The outbox read the sinks use (`GetRecordsFromOutboxAsync`, `EvDbMessageFilter`)
  is changed for this.
- New code does not look like the code around it.

## Parity with eventualize-js

| eventualize-js | EvDb | Note |
| --- | --- | --- |
| `factory.goToOffset(id, offset, …, pageSize)` | generated `GetTimeTravelAsync(id, startingOffset, options)` | |
| `stream.event`, `views`, `messages` | `step.Event`, `step.Views`, `step.Messages` | |
| `forward(steps)` | `await foreach` | the caller can `Take` or `Skip` |
| `isHead` | the enumeration ends | with `CompleteIfEmpty`, the default |
| reads storage again at the head on `forward` | `ContinueWhenEmpty` polls with the existing delay strategy | goes further |
| messages computed again by current code | messages **read from storage** | **Deliberate difference.** They are the record of what happened, saved in the event's transaction. |
| `RangeError` (negative offset, offset not found, bad page size) | `ArgumentOutOfRangeException` | |
| OTel span `eventualize.stream.goToOffset` | EvDb activities (see Tracing) | |
| no `append` / `store` | no write members at all | |
| `goToTime`, backward | not supported | same |

## Approaches considered

**A. Core owns the loop, with one new message read on the existing stream adapter.** *(picked)*
Core reads events through the existing `GetEventsAsync` and cuts them into
batches. It reads each batch's messages, folds the views and yields one step
per event. Each adapter adds one indexed query. The cost is two round trips per
batch.

**B. Each adapter owns the whole Time Travel.** This needs one joined query per
batch. The cost is that batching, polling and folding are written three times
(Relational, MongoDB, Testing). A join across shards is also awkward in
MongoDB. Rejected because it is not DRY.

**C. Extend the outbox read the sinks use** with stream and offset filters.
Rejected because that read is ordered by stored time across streams for the
sinks, and changing its public filter puts them at risk.

The owner picked **A**: "everything that is common should be common". The
message read lives on the same storage adapter that handles everything else
for the stream.

## Design

### Public surface

New types in `EvDb.Abstractions`, namespace `EvDb.Core`, one file each:

```csharp
/// One step of a Time Travel: an event and the stream as it was right after it.
public readonly record struct EvDbTimeTravelStep<TViews>(
    EvDbEvent Event,
    TViews Views,                          // live: the same object, folded in place on the next step
    IImmutableList<EvDbMessage> Messages);

public readonly record struct EvDbTimeTravelOptions
{
    public EvDbTimeTravelOptions() { }
    public static EvDbTimeTravelOptions Default { get; } = new EvDbTimeTravelOptions();

    /// Events per batch read from storage (Glossary: Batch). Default 100.
    public int BatchSize { get; init; } = 100;
    /// View names to fold (Glossary: Selected Views). Empty means all views.
    public IImmutableList<string> SelectedViews { get; init; } = ImmutableList<string>.Empty;
    /// What happens at the head. Default: complete.
    public EvDbContinuousFetchOptions Fetch { get; init; } = EvDbContinuousFetchOptions.CompleteIfEmpty;
}
```

The generator emits this on each `I{Stream}Factory`, which is empty today, and
implements it on the factory class:

```csharp
IAsyncEnumerable<EvDbTimeTravelStep<{Stream}Views>> GetTimeTravelAsync<TId>(
    TId streamId,
    long startingOffset,
    EvDbTimeTravelOptions? options = null,
    CancellationToken cancellationToken = default) where TId : notnull;
```

- The typed method is a thin generated wrapper over a non-generic Core method
  on `EvDbStreamFactoryBase<T>`. **That Core method is `protected`** (owner
  decision). It becomes public, likely on a new interface, when the viewer is
  designed; adding it then breaks no one. This follows the repo's "Core does the work,
  generated code adds the types" pattern (`OnCreate`, `{Stream}Views`,
  `AppendAsync` → `AppendEventAsync`).
- The Core method yields steps whose views are `IImmutableList<IEvDbViewStore>`.
- The wrapper builds one `new {Stream}Views(views)` and reuses it for every step.
- `Views` is the same object on every step. A caller who keeps a step after
  moving on sees later state. This is documented on the type rather than
  guarded by copying the state on every step.
- With Selected Views, `{Stream}Views` is built from the full list. Views that
  were not selected stay at their empty state, and the XML docs say so. *(My
  call: this keeps the existing `{Stream}Views` ctor unchanged.)*

### Storage adapter

One new method on the existing `IEvDbStorageStreamAdapter`. It works on one
shard at a time, like `GetRecordsFromOutboxAsync(shard, …)`:

```diff
 public interface IEvDbStorageStreamAdapter : IEvDbChangeStream
 {
     IAsyncEnumerable<EvDbEvent> GetEventsAsync(EvDbStreamCursor streamCursor, CancellationToken cancellation = default);
+    /// <summary>
+    /// Gets the stored outbox messages of one stream within an offset range, from one shard.
+    /// </summary>
+    /// <param name="shard">The shard (table/collection) of the messages</param>
+    /// <param name="address">The stream address</param>
+    /// <param name="fromOffset">The first offset (inclusive)</param>
+    /// <param name="toOffset">The last offset (inclusive)</param>
+    /// <param name="cancellation">The cancellation.</param>
+    /// <returns>Messages ordered by offset</returns>
+    IAsyncEnumerable<EvDbMessageRecord> GetMessagesAsync(
+        EvDbShardName shard,
+        EvDbStreamAddress address,
+        long fromOffset,
+        long toOffset,
+        CancellationToken cancellation = default);
     Task<long> GetLastOffsetAsync(EvDbStreamAddress address, CancellationToken cancellation = default);
     Task<StreamStoreAffected> StoreStreamAsync(...);
 }
```

- There is no default implementation. An adapter that silently returned
  nothing would hide missing messages.
- Adding the method breaks third-party adapters. It ships in 7.0.0 with
  part 1.
- **Why per shard:** converting `EvDbMessageRecord` to `EvDbMessage` leaves
  `ShardName` uninitialized, and reading it throws. Core knows the shard it
  asked for, so it sets `ShardName` on each message.

**A shard with no table or collection means no messages** (owner decision).
Every message is saved in its event's transaction, so a shard that was never
migrated never held any. All adapters behave the same: Postgres and SQL Server
return empty for a missing table instead of failing (detect by the database's
"undefined table" error or an existence check, the builder's choice, cached
per shard), MongoDB already returns empty, and Testing returns empty for an
unknown shard.

**Query, per adapter:**

| Adapter | How |
| --- | --- |
| Relational | A new `GetMessagesOfStream` template on `EvDbStreamAdapterQueryTemplates`, with the shard spliced in by `string.Format` like `GetMessages`. Postgres and SQL Server get their own `QueryProvider` text. New parameter names go in `EvDbStoreNames.Parameters.Message` (`FromOffset`, `ToOffset`). |
| MongoDB | A filter extension in `QueryProvider` (StreamType = and StreamId = and Offset between). The collection comes from the shard, like the outbox read. |
| Testing | Reads `EvDbTestingStreamData.Messages`. |

Things the query must not copy from the existing outbox read:

- the "trim the last ms" late-arrival guard;
- the `HashSet<Guid>` duplicate check, which exists only for the time-based
  cursor;
- the self-comparing `WHERE @StreamType = @StreamType` in SQL Server
  `GetLastOffset`.

Existing indexes already cover the query, so there is no schema change:

- Postgres: `ix_{shard}` on `(stream_type, stream_id, offset, channel, message_type)`.
- SQL Server: primary key `(stream_type, stream_id, offset, channel, message_type)`.
- MongoDB: `evb_outbox_unique_idx` on the same fields.

### Shards

No list of a stream's shards exists today. Shards appear only as a private
switch in generated outbox code, and are passed explicitly to migrations.

- The outbox generator emits a public static list on `{Outbox}Base`. It holds
  `DEFAULT_SHARD_NAME` plus every `Shards` member. The name must not clash
  with the nested `Shards` enum, for example `ALL_SHARDS`.
- `EvDbStreamFactoryBase<T>` gets a **non-abstract**
  `protected virtual IImmutableList<EvDbShardName> OutboxShards`, empty by
  default. It must not be abstract, because hand-written subclasses exist.
- The stream factory generator knows the outbox type from
  `EvDbStreamFactoryAttribute<TEvents, TOutbox>` and overrides `OutboxShards`
  with `{Outbox}.ALL_SHARDS`, only when `TOutbox` is a generated outbox (a hand-written producer has no list and keeps the empty default).
- A stream without an outbox keeps the empty list. Core then skips the message
  read and yields empty `Messages`.
- One payload can fan out to several shards, as separate messages. All of them
  appear in `Messages`, each with its own `ShardName`.

### Core loop

A non-generic method on `EvDbStreamFactoryBase<T>`, written once:

1. **Validate:** `startingOffset < 1`, or `BatchSize < 1` →
   `ArgumentOutOfRangeException`. Offsets start at 1.
2. **Selected Views:** take the view factories named in `SelectedViews`, or all
   of them if it is empty. An unknown name → `ArgumentException`. For each
   factory, read its Base Snapshot with
   `viewFactory.GetAsync(address, Options, TimeProvider, maxOffset: startingOffset, cancellationToken)`.
3. **Fold start** = `min(lowest StoreOffset + 1, startingOffset)` among the selected views, or `startingOffset` when none are selected. A snapshot exactly at `startingOffset` must not skip the first step; `ApplyEvent` already ignores events a view has folded. *(Builder check.)*
4. **Loop:**
   1. Read events with `GetEventsAsync(new EvDbStreamCursor(address, next))`.
      Stop after `BatchSize` events; disposing the enumerator ends the read.
      The adapter reads 300 rows at a time internally, and Core does not rely
      on that.
   2. If the batch has events at or after `startingOffset`, read that part of
      the range with one `GetMessagesAsync` per shard. Set `ShardName`, then
      group the messages by offset. Within one offset, keep shard order, then
      channel, then message type. Every adapter returns this order; no store
      records insertion order.
   3. For each event, apply it to the selected views. If
      `offset >= startingOffset`, yield a step.
   4. Set `next` = last offset + 1.
   5. If the batch was short, apply `Fetch`: either complete, or wait with
      `DelayWhenEmptyAsync` and read again.
5. **Offset not found:** with `CompleteIfEmpty`, if the stream ends before
   `startingOffset` → `ArgumentOutOfRangeException` ("Offset N not found in
   stream {type}/{id}"). With `ContinueWhenEmpty`, it waits for the offset.

These views are never attached to a stream, so nothing can call store on them,
and snapshot strategies never run.

**`DelayWhenEmptyAsync` moves.** It lives in
`EvDb.Adapters.Store.Abstractions`, which depends on Core, so Core cannot call
it. It moves to `EvDb.Abstractions/Extensions/`, next to `TaskExtensions`, and
the adapters' call sites follow it. Its sibling `GetEvDbStorageContextFallback`
stays where it is.

### Testing adapter offset fix (bug that predates this work)

The Testing adapter's `GetEventsAsync` treats the cursor as **exclusive**
(`SkipWhile(offset <= cursor.Offset)`). SQL and MongoDB treat it as inclusive
(`>= SinceOffset`), and the factory passes `lowest + 1`. As a result, the
Testing store skips one event. It is fixed to be inclusive, with a test first,
before Time Travel tests rely on it.

### Tracing and logging

- Activities are named and tagged like the existing factory ones:
  - `EvDb.Factory.TimeTravel`, with stream tags from `ToOtelTagsToOtelTags()`;
  - a child `EvDb.Factory.TimeTravel.Batch` for each batch;
  - a `TAG_SHARD_NAME` tag on each message read.
- Core logging uses `[LoggerMessage]` methods in Core's own `Logs`.
- Adapters call `LogQuery` before each query, as they do today.

### Tests

The rollout order follows part 1:

1. interface and Core, with unit tests;
2. the Testing adapter with shared base tests;
3. Postgres and SQL Server;
4. MongoDB;
5. the changelog.

- **Unit tests** (Core loop, FakeItEasy, `Steps.cs` style, `Kind=UnitTest`):
  - batch boundaries at 99, 100, 101 and 250 events;
  - Starting Offset in the middle of a batch;
  - Base Snapshot at the offset, before it, and missing;
  - Selected Views, including an unknown name;
  - offset not found, and an offset less than 1;
  - messages grouped by offset across two shards, each with `ShardName` set;
  - no outbox, so no message read;
  - `ContinueWhenEmpty` picks up an event appended later;
  - nothing is stored, checked with `A.CallTo(...).MustNotHaveHappened()` on
    the store methods.
- **Integration tests:** an abstract `TimeTravelBaseTests` and one subclass per
  adapter (`Postgres…`, `SqlServer…`, `MongoDB…`, `TestingStore…`), with
  `Kind=Integration` and `DB=…` traits, like `SnapshotCapBaseTests`:
  - `GetMessagesAsync` reads an inclusive range and ignores other streams and
    shards;
  - `GetMessagesAsync` on a shard that was never migrated returns empty, on
    every adapter;
  - an end-to-end Time Travel over a stored School stream with outbox messages
    in several shards.
- **Generator tests:** verified snapshots re-accepted, plus a snapshot that
  covers an outbox with shards (the `ALL_SHARDS` list and the `OutboxShards`
  override).

## Conventions to follow

From a survey of the repo:

- **Types:** `public readonly record struct EvDb…`, one type per file, named
  after the file. Do not add `[GenerateBuilderPattern]`; it is not in use.
- **Cancellation parameter name** follows the layer: `cancellation` on adapter
  methods, `cancellationToken` on factory methods.
- **Async iterators:** use `[EnumeratorCancellation]`, and start with
  `if (cancellation.IsCancellationRequested) yield break;`.
- **Interface implementations:** adapters implement interface members
  explicitly (`async IAsyncEnumerable<…> IEvDbStorageStreamAdapter.GetMessagesAsync(…)`).
- **Layout:** a `#region Name` / `#endregion // Name` around each member.
- **XML docs:** in the existing style
  (`<param name="cancellation">The cancellation.</param>`).
- **Return types:** `Task`, not `ValueTask`, except for the append path.
- **Odd names stay as they are:** `ToOtelTagsToOtelTags` and others are real
  names. Do not "fix" them.
- **Generator changes** require re-accepting the `*.verified.cs` snapshots.
  Generated code must never contain `TimeProvider.System`.

## Left to the builder

- Names of internal helpers and log messages.
- Exact query text for each database, following each adapter's existing query
  provider.
- The namespace of the moved `DelayWhenEmptyAsync`. If it changes, update the
  adapters' usings.
