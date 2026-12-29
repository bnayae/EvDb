# Changelog

All notable changes to EvDb are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [7.0.0] - Unreleased

### Breaking: snapshot reads at an offset, typed snapshot adapter removed

This release prepares time travel (replaying a stream from a past offset). Snapshot reads can be capped at an offset, and
the typed snapshot storage adapter, which had no known users, is removed. No storage schema changes.

- **Snapshot reads take an optional cap.** `IEvDbStorageSnapshotAdapter.GetSnapshotAsync(viewAddress, long? maxOffset = null,
  CancellationToken cancellation = default)` returns the latest snapshot whose offset is at or below `maxOffset`, or the
  empty snapshot (offset 0) when there is none. Without `maxOffset` it returns the latest snapshot, as before. A negative
  `maxOffset` throws `ArgumentOutOfRangeException`. Postgres, SQL Server, MongoDB and the Testing adapter implement it; the
  existing snapshot primary key (Postgres, SQL Server) and `evb_snapshots_idx` (MongoDB) cover the query.
- **`IEvDbViewFactory.GetAsync` takes the same optional `maxOffset`** (before the `CancellationToken`), and the generated
  view factories pass it to the snapshot adapter. Loading a stream with `IEvDbStreamFactory<T>.GetAsync` is unchanged.
- **The typed snapshot storage adapter is removed:** `IEvDbTypedStorageSnapshotAdapter`,
  `IEvDbTypedSnapshotStorageAdapterFactory`, `EvDbTypedStorageStreamAdapter`, `EvDbStoredSnapshotResult<TState>` and
  `EvDbStoredSnapshotData<TState>`, and the generated views' constructors that took the typed adapter. Its save path had
  been compiled out (`TYPED_STORAGE_ADAPTER`) and its DI registrations commented out, so only reads ever ran.
  `EvDbStoredSnapshotResultBase` and `EvDbStoredSnapshotDataBase` stay.

### Added: Time Travel, a read-only stream of a past state

- **`I{Stream}Factory.GetTimeTravelAsync(streamId, startingOffset, EvDbTimeTravelOptions? options = null, CancellationToken)`**
  (generated) returns `IAsyncEnumerable<EvDbTimeTravelStep<{Stream}Views>>`. It replays the stream from `startingOffset`, one
  step per event. Each step carries the `Event`, the `Views` (the same live object at every step, folded up to that event) and
  the `Messages` that event produced, read from storage with `ShardName` set (within one offset: by shard, then channel, then
  message type). It never writes.
- **`EvDbTimeTravelOptions`:** `BatchSize` (events read per round trip, default 100), `SelectedViews` (fold only these views,
  matched against the view's storage name, `IEvDbViewFactory.ViewName`) and `Fetch` (`CompleteIfEmpty`, the default, ends at the
  head of the stream; `ContinueWhenEmpty` keeps polling for new events).
- **Errors:** `ArgumentOutOfRangeException` for `startingOffset < 1`, for `BatchSize < 1`, and for `Offset N not found` (only
  with `CompleteIfEmpty`); `ArgumentException` for an unknown selected view.
- **`{Outbox}Base.ALL_SHARDS`** (generated) lists the outbox's shards.

### Breaking: reading stored messages

Time Travel reads the messages a stream already stored, so storage adapters gained a read for them.

- **`IEvDbStorageStreamAdapter.GetMessagesAsync(EvDbShardName shard, EvDbStreamAddress address, long fromOffset, long toOffset,
  CancellationToken cancellation = default)`** is new. A custom storage adapter must implement it; a shard with no table or
  collection must yield nothing. Postgres, SQL Server, MongoDB and the Testing adapter implement it.
- **The relational adapter base has a new `protected abstract bool IsUndefinedTableException(Exception)`.** A custom relational
  subclass must implement it, so a shard whose table does not exist reads as no messages.
- **A hand-written implementation of a generated `I{Stream}Factory` interface must add `GetTimeTravelAsync`.**
- **`DelayWhenEmptyAsync` moved** from `EvDb.Adapters.Internals` (`EvDb.Adapters.Store.Abstractions`) to
  `EvDbContinuousFetchOptionsExtensions` in `EvDb.Core` (`EvDb.Abstractions`), so Time Travel and the adapters share it. Update
  the `using` if you called it.

### Fixed

- **The Testing adapter keeps more than one snapshot per view.** Storing a second snapshot for the same view threw
  `An element with the same key but a different value already exists`.
- **The Testing adapter reads events from the cursor offset inclusively.** `GetEventsAsync` skipped the event at the cursor's
  offset, unlike the Postgres, SQL Server and MongoDB adapters, so a read from offset N returned events N+1 and up.

### Upgrading from 6.x

- A custom `IEvDbStorageSnapshotAdapter` must add the `long? maxOffset` parameter and honor it.
- Code that calls `GetSnapshotAsync` or `IEvDbViewFactory.GetAsync` with the `CancellationToken` as a positional argument
  no longer compiles; name it (`cancellation:` / `cancellationToken:`).
- Code that used the typed snapshot adapter must move to `IEvDbStorageSnapshotAdapter`.
- A custom `IEvDbStorageStreamAdapter` must implement `GetMessagesAsync`, and a custom relational adapter subclass must
  implement `IsUndefinedTableException`.
- A hand-written implementation of a generated `I{Stream}Factory` must add `GetTimeTravelAsync`.
- Code that called `DelayWhenEmptyAsync` must change its `using` to `EvDb.Core` (`EvDbContinuousFetchOptionsExtensions`).

## [6.0.1] - Unreleased

### Fixed

- **Streams longer than one batch (300 events) can be read without a snapshot.** `GetEventsAsync` in the relational adapter
  left each batch's reader open and ran the next batch's query on the same connection. Postgres threw
  `NpgsqlOperationInProgressException: A command is already in progress`, and SQL Server without
  `MultipleActiveResultSets=True` threw `There is already an open DataReader associated with this Connection`. Each batch's
  reader is now disposed before the next query. The Postgres snapshot read also disposes its command and reader.
  - Reads now match the 5.0.0 note that `MultipleActiveResultSets=True` is not required: the 5.0.0 change only covered
    saves, and reading a long stream without MARS still failed until now.
  - Existing tests missed it because a stream with views snapshots on every save, so its reads start near the tip, and the
    shared SQL Server test connection string turns MARS on. New limit tests run on both providers with MARS off.
- **Payloads and snapshot state are no longer size-limited.**
  - SQL Server: the snapshot `state` column was `VARBINARY(8000)`; storing a bigger snapshot threw `String or binary data
    would be truncated`. The event and outbox `payload` columns, and their table types, were `VARBINARY(4000)`, and the
    adapter declared the table-valued parameter as `VARBINARY(4000)` too, so **a larger event or outbox payload was silently
    truncated to 4,000 bytes**. All four are now `VARBINARY(MAX)`.
  - Postgres: the outbox `payload` column had `CHECK (octet_length(payload) <= 4000)`; the upper bound is removed (the
    non-empty check stays). Event payloads and snapshot state were already unbounded `JSON`.
  - MongoDB is unchanged (16 MB per document, as before).

### Upgrading an existing relational store

New environments get the new columns from the admin scripts. An existing store keeps working until it is altered, with
one change on SQL Server: a payload over 4,000 bytes (or a snapshot over 8,000 bytes) is now rejected with `String or
binary data would be truncated` instead of being silently cut, because the adapter sends it whole and the old table type
or column refuses it. Names follow the 6.0.0 notes below (`<schema>`, `<prefix>`, `<shard>`).

- **SQL Server.** A check constraint reads each column, so it is dropped and re-created around the `ALTER COLUMN`:

  ```sql
  ALTER TABLE <schema>.<prefix>snapshot DROP CONSTRAINT CK_<schema>_<prefix>snapshot_json_data_not_empty;
  ALTER TABLE <schema>.<prefix>snapshot ALTER COLUMN state VARBINARY(MAX) NOT NULL;
  ALTER TABLE <schema>.<prefix>snapshot ADD CONSTRAINT CK_<schema>_<prefix>snapshot_json_data_not_empty CHECK (LEN(state) > 0);

  ALTER TABLE <schema>.<prefix>events DROP CONSTRAINT CK_<schema>_<prefix>event_json_data_not_empty;
  ALTER TABLE <schema>.<prefix>events ALTER COLUMN payload VARBINARY(MAX) NOT NULL;
  ALTER TABLE <schema>.<prefix>events ADD CONSTRAINT CK_<schema>_<prefix>event_json_data_not_empty CHECK (LEN(payload) > 0);

  -- per outbox shard table
  ALTER TABLE <schema>.<prefix><shard> DROP CONSTRAINT CK_<schema>_<prefix><shard>_json_data_not_empty;
  ALTER TABLE <schema>.<prefix><shard> ALTER COLUMN payload VARBINARY(MAX) NOT NULL;
  ALTER TABLE <schema>.<prefix><shard> ADD CONSTRAINT CK_<schema>_<prefix><shard>_json_data_not_empty CHECK (LEN(payload) > 0);
  ```

  Then drop and re-create the procedures and table types from the admin script, as in the 6.0.0 notes: the procedures
  first (`<prefix>InsertEventsBatch_Events`, `<prefix>InsertOutboxBatch_<shard>`), then the types (`<prefix>EventsTableType`,
  `<prefix>OutboxTableType`), whose `payload` is now `VARBINARY(MAX)`. Until then, payloads over 4,000 bytes are
  rejected by the old table types.
- **Postgres**, per outbox table. The check is unnamed in the script, so look its name up first:

  ```sql
  SELECT conname FROM pg_constraint
   WHERE conrelid = '<outbox>'::regclass AND contype = 'c'
     AND pg_get_constraintdef(oid) LIKE '%<= 4000%';

  ALTER TABLE <outbox> DROP CONSTRAINT <conname>;
  ALTER TABLE <outbox> ADD CHECK (octet_length(payload) > 0);
  ```

## [6.0.0] - 2026-12-13

### Breaking: CloudEvents compatibility

This release reshapes the outbox and event storage so that an outbox message maps 1:1 to a CloudEvent (id, source, type,
subject, time, datacontenttype, traceparent, baggage, spec version). Most of the changes are not backward compatible:
the storage schema changes in every adapter, and applications that read the outbox, the sinks' JSON or the trace context
need code changes. Read **Upgrading** below before moving an existing store to 6.0.0.

- **The stored trace context is split in two, and `tracestate` is dropped.**
  - The `telemetry_context` column (events and outbox) is replaced by two nullable columns, `traceparent` (the W3C `traceparent`)
    and `baggage` (the W3C `baggage` header). MongoDB gets the same two string fields. `tracestate` is no longer stored.
  - `IEvDbEventMeta` and `IEvDbMessageMeta` expose `TraceParent` and `Baggage` strings instead of `TelemetryContext`;
    `EvDbMessageRecord` and `EvDbMessage` do the same and add `SpecVersion`.
  - `EvDbTelemetryContextName`, `SerializeTelemetryContext` and `ToTelemetryContext` are removed. Use the new
    `EvDbTraceContext` (`TraceParent`, `Baggage`, `ToActivityContext()`, `ToBaggage()`) and the `GetTraceContext()` extensions
    on `IEvDbEventMeta` and `EvDbMessageRecord`.
  - **The JSON body of the built-in sinks changes.** The serialized `EvDbMessageRecord` no longer has a `telemetryContext`
    object; it has `traceParent` and `baggage` string properties and a `specVersion` property. Update consumers of
    `SendToKafka`, `SendToSNS` and `SendToSQS` messages.
- **Sinks forward the stored baggage.** The Kafka, SNS and SQS sinks inject the message's stored `baggage` into the outgoing message
  (it was empty); `traceparent` stays the sink's own publish span. The sinks still use the OpenTelemetry default propagator, so propagation stays a
  no-op until the OpenTelemetry SDK is configured (unchanged from 5.x).
- **`serialize_type` is a media type.** The outbox serializer's `SerializerType` must be a media type
  (`type/subtype`, RFC 6838), because it is stored as-is and can be copied into a CloudEvents `datacontenttype` or a Kafka
  `content-type` header.
  - The default JSON serializer now stores `application/json` (it stored `json-default`). `json` (any case) returned by a
    serializer is still accepted and normalised to `application/json` (`EvDbMediaType.Normalize`).
  - A custom serializer that returns anything else that is not a valid media type makes `Append` throw. Change such
    serializers to a media type such as `application/avro` or `application/vnd.my-comp.prefix+json`.
  - `IEvDbOutboxSerializer.DefaultFormat` is now `application/json`.
  - MongoDB stores a payload as a BSON document only for JSON media types (`application/json` or any `*+json`); other
    media types are stored as binary.
- **`message_type` is wider.** Postgres `VARCHAR(255)` (was `VARCHAR(150)`), SQL Server `VARCHAR(255)` (was `NVARCHAR(100)`;
  `VARCHAR` rather than `NVARCHAR` because the column is part of the clustered primary key and `NVARCHAR(255)` would exceed
  SQL Server's 900-byte key limit). The width fits a full CloudEvents type such as `com.my-comp.wallet.deposit`.
- **New, optional: `[EvDbCloudEvent]` on a stream factory.** It makes the stream's outbox messages CloudEvents-ready:
  - The stored `message_type` is the full CloudEvents type `{domain}[.{streamType}].{messageType}`, for example
    `com.my-comp.wallet.deposit`, and the new `spec_version` column holds the spec version (default `1.0`).
  - Parameters: `domain`; `CloudEventDomainFormatter` (`Keep`, or `Reverse` to turn `my-comp.com` into `com.my-comp`);
    `TypeBehavior` (`CloudEventTypeBehavior.WithStreamType` by default, or `None` to leave the stream type out); `SpecVersion`.
  - Streams without the attribute are unchanged: the short message type, and a null `spec_version`.
  - The generator validates the attribute at compile time (see the diagnostics below). The runtime form is
    `EvDbCloudEventSettings` (`TypePrefix`, `SpecVersion`).
  - Every generated outbox class gets a `MessageTypes` class with a `const string` per message type, holding the type as
    stored. **Filters must use them**: with the attribute, `AddMessageType("deposit")` no longer matches the stored
    `com.my-comp.wallet.deposit`; use `AddMessageType(WalletOutbox.MessageTypes.Deposit)`.
  - Sample: `Samples/EvDb.Samples.DebeziumCloudEvents`, stock Debezium turning the outbox into binary-mode CloudEvents on Kafka.
- **Source generator diagnostic ids are now `EvDb00NN`.** The existing ones are `EvDb0013` to `EvDb0017` (`EvDb0014` is the
  missing stream type). New: `EvDb0018` invalid `[EvDbCloudEvent]` domain, `EvDb0019` empty spec version, `EvDb0020` stream type
  that cannot be part of a CloudEvents type (`:` or `/`), `EvDb0021` CloudEvents type longer than 255 characters (all errors),
  and `EvDb0022` message type that already starts with the domain (warning). Update any `NoWarn` or `.editorconfig`
  entries that used the old ids.
- **5.x rows are not readable as-is.** The columns changed, `serialize_type` values are `json-default` instead of a media
  type, and the telemetry data is in a column that no longer exists. Migrate with the steps below before reading
  5.x data with 6.0.0.

### Upgrading from 5.x

Stop the writers (and any sink or Debezium reader) first. Names below use `<prefix>` for the table-name prefix and `<outbox>`
for each outbox shard table (Postgres tables are in the `public` schema unless you configured another).
New environments get all of this from the 6.0.0 admin scripts.

- **Postgres**, for the events table and for every outbox table:

  ```sql
  ALTER TABLE <prefix>events
      DROP COLUMN telemetry_context,
      ADD COLUMN traceparent VARCHAR(128) NULL,
      ADD COLUMN baggage TEXT NULL;

  ALTER TABLE <outbox>
      DROP COLUMN telemetry_context,
      ADD COLUMN traceparent VARCHAR(128) NULL,
      ADD COLUMN baggage TEXT NULL,
      ADD COLUMN spec_version VARCHAR(16) NULL,
      ALTER COLUMN message_type TYPE VARCHAR(255);

  UPDATE <outbox> SET serialize_type = 'application/json' WHERE serialize_type = 'json-default';
  ```

- **SQL Server**, for the events table and for every outbox table. Names: `<schema>` is the storage schema (`dbo`), `<prefix>`
  the table-name prefix as it appears in the tables (for example `dev_evdb_`, so the events table is `dbo.dev_evdb_events`),
  `<shard>` the outbox shard (`default`). `message_type` is part of the primary key, an index and a check constraint, so
  those are dropped and re-created around the `ALTER COLUMN`; the constraint and index names are the ones the admin script
  generates, and include the schema.

  ```sql
  ALTER TABLE <schema>.<prefix>events DROP COLUMN telemetry_context;
  ALTER TABLE <schema>.<prefix>events ADD traceparent VARCHAR(128) NULL, baggage NVARCHAR(MAX) NULL;

  -- per outbox shard table
  ALTER TABLE <schema>.<prefix><shard> DROP COLUMN telemetry_context;
  ALTER TABLE <schema>.<prefix><shard> ADD traceparent VARCHAR(128) NULL, baggage NVARCHAR(MAX) NULL, spec_version VARCHAR(16) NULL;

  DROP INDEX IX_<shard>_channel_<schema>_<prefix> ON <schema>.<prefix><shard>;
  ALTER TABLE <schema>.<prefix><shard> DROP CONSTRAINT CK_<schema>_<prefix><shard>_message_type_not_empty;
  ALTER TABLE <schema>.<prefix><shard> DROP CONSTRAINT PK_<schema>_<prefix><shard>;
  ALTER TABLE <schema>.<prefix><shard> ALTER COLUMN message_type VARCHAR(255) NOT NULL;
  ALTER TABLE <schema>.<prefix><shard> ADD CONSTRAINT PK_<schema>_<prefix><shard>
      PRIMARY KEY (stream_type, stream_id, [offset], channel, message_type);
  ALTER TABLE <schema>.<prefix><shard> ADD CONSTRAINT CK_<schema>_<prefix><shard>_message_type_not_empty
      CHECK (LEN(message_type) > 0);
  CREATE INDEX IX_<shard>_channel_<schema>_<prefix> ON <schema>.<prefix><shard> (stored_at, channel, message_type, [offset]);

  UPDATE <schema>.<prefix><shard> SET serialize_type = 'application/json' WHERE serialize_type = 'json-default';
  ```

  Then drop and re-create the table types and the procedures from the 6.0.0 admin script. Drop the procedures first
  (`<schema>.<prefix>InsertEventsBatch_Events`, `<schema>.<prefix>InsertOutboxBatch_<shard>`), then the types
  (`<schema>.<prefix>EventsTableType`, `<schema>.<prefix>OutboxTableType`), then create the types and procedures again. The types gain `traceparent` and `baggage`
  (and the outbox type `spec_version`), and `message_type` is `VARCHAR(255)`.
- **MongoDB** has no schema to alter. Events and outbox documents use the string fields `traceparent` and `baggage`, and
  outbox documents also `spec_version`. Old `telemetry_context` fields are not read (the stored trace is ignored), and an
  outbox document whose `serialize_type` is `json-default` is not read as a JSON payload: update it to `application/json`.
- **Data in `telemetry_context` is not carried over.** If you need the old trace of existing rows, copy it into
  `traceparent` and `baggage` before dropping the column.
- **Code:** replace `TelemetryContext` reads with `TraceParent` and `Baggage` (or `GetTraceContext()`), custom outbox
  serializers must return a media type, outbox filters that match a message type of a `[EvDbCloudEvent]` stream use the
  generated `MessageTypes`, and consumers of the sinks' JSON read `traceParent` and `baggage`.
- A store that is still on 5.0 also needs the event `headers` column from the 5.1.0 notes below.

### Fixed

- **The source generator no longer crashes on a message without `[EvDbDefineMessagePayload]`.** A message type attached
  to an outbox without the attribute now gets the existing `EvDb0015` error instead of a `NullReferenceException` in the
  generator.

## [5.1.0] - 2026-12-13

### Added

- **Event headers.** Events carry application-defined string headers, `IEvDbEventMeta.Headers` (`EvDbEventHeaders`), stamped
  when the event is appended by an optional `IEvDbEventHeadersProvider` registered in the service collection.
  Use it for metadata that belongs to every event, such as a tenant, feature flags or a correlation id.
  - Generated stream factories take an optional `IEvDbEventHeadersProvider? headersProvider = null`, so DI injects it when
    registered. Without a provider, headers are empty.
  - `EvDbEventHeaders` is an immutable, ordinal, sorted map of strings; `ToJson()` writes a JSON object of strings with keys in
    ordinal order (`null` when empty) and `FromJson` reads it back.
  - Stored by every adapter: a `headers` column (Postgres `JSON NULL`, SQL Server `NVARCHAR(MAX) NULL`), a `headers`
    sub-document in MongoDB, and in memory in the Testing adapter. Outbox messages do not carry headers.
  - **Upgrading an existing relational store:** new environments get the column from the admin scripts. For an existing one:
    - Postgres: `ALTER TABLE <prefix>events ADD COLUMN headers JSON NULL;`
    - SQL Server: `ALTER TABLE <prefix>events ADD headers NVARCHAR(MAX) NULL;`, then drop and re-create
      `<prefix>InsertEventsBatch_Events` and `<prefix>EventsTableType` from the 5.1.0 admin script (the table type gains a
      trailing `headers NVARCHAR(MAX) NULL` column).

### Fixed

- **SQL Server reads `StoredAt`.** Events read back from SQL Server had a null `StoredAt`; the query now selects it, as Postgres
  and MongoDB already did.

- **Generated code no longer references `TimeProvider.System`.** Generated stream factories, view factories and views pass the
  caller's `TimeProvider?` through unchanged, and `EvDb.Core` substitutes `TimeProvider.System` for `null` inside its own assembly.
  - Consumers that ban `TimeProvider.System` (for example with `Microsoft.CodeAnalysis.BannedApiAnalyzers`, RS0030) can now compile
    generated code without suppressions.
  - The `EvDbView` constructors now accept `TimeProvider?`. Behaviour is unchanged for callers that pass nothing.

## [5.0.1] - 2026-12-07

### Fixed

- **`EvDb.Net.*` packages depend on `EvDb.Net.*` ids.** In 5.0.0 they still depended on the unprefixed ids,
  for example `EvDb.Net.Core` on `EvDb.Abstractions` 5.0.0 and `EvDb.Net.Adapters.Store.EvDbPostgres` on
  `EvDb.Adapters.Store.EvDbRelational` 5.0.0, which do not exist, so restoring any of them failed with NU1102.
  - Cause: the release workflow restored without `-p:EvDbPackagePrefix` and built `--no-restore` with it;
    pack reads the ids of project-reference dependencies from the restore output.
  - The workflow now passes the prefix to restore and build, and a new step fails the release before anything is
    pushed when a package depends on an `EvDb.*` id outside the prefix.
  - Use 5.0.1 or later; 5.0.0 of the `EvDb.Net.*` line cannot be restored.

## [5.0.0] - 2026-12-06

Released as a new major version: see Breaking.

### Breaking

- **Target framework is now `net10.0` (was `net8.0`).** .NET 8 and .NET 9 reached end of support on 2026-11-10.
  Applications on .NET 10 or .NET 11 can consume the packages; applications still on .NET 8 cannot.
- **Building the repo requires the .NET 10 SDK or later.** C# `LangVersion` is 14.0.
- **The source generator is compiled against Roslyn 5.0**, so it needs a compiler from the .NET 10 SDK or later.
  With an older compiler it is not loaded; you get warning CS9057 and missing generated types.
- **Array-typed record members now compare by content, not by reference.** They use Generator.Equals `[OrderedEquality]`: same elements in the same order.
  - Affected: `EvDbStoredSnapshotData.State`, `EvDbStoredSnapshotResult.State` (`byte[]`) and `EvDbAdminQueryTemplates.CreateEnvironment` (`string[]`).
  - Two snapshots with identical state bytes in different arrays are now equal and have the same hash code. Before, they were not equal.
  - `Equals` and `GetHashCode` now walk the whole array.

### Changed

- **All NuGet dependencies were upgraded to their latest compatible versions**, and versions are now managed in one place:
  [`Directory.Packages.props`](Directory.Packages.props) (NuGet Central Package Management, with transitive pinning).
  - Projects reference packages without a `Version` attribute.
  - Every package, direct or transitive, resolves to exactly one version across the repo.
- **Dependency versions are published as ranges `[built-against, first-untested-major)`**, for example `OpenTelemetry.Api [1.21.0, 2.0.0)`.
  - Consumers can move to any newer minor or patch release of a dependency, or to a newer major we have tested, without NuGet conflicts (NU1107 error, NU1608 warning).
  - Untested majors stay out.
  - Our own build still resolves exactly the lower bound, because NuGet picks the lowest version in a range.
  - 0.x packages are capped at the next minor.
- **Version policy (see the header of `Directory.Packages.props`):**

  | Dependency | Built against | Also tested with | Published range |
  | --- | --- | --- | --- |
  | `Microsoft.Extensions.*` (platform packages) | 10.0.15 | 11.0.0 | `[10.0.15, 12.0.0)` |
  | `Microsoft.Extensions.Resilience`, `Telemetry.Abstractions` | 11.0.1 | — | `[11.0.1, 12.0.0)` |
  | `Npgsql`, `Npgsql.OpenTelemetry` | 10.0.4 | 11.0.0 | `[10.0.4, 12.0.0)` |
  | `Microsoft.Data.SqlClient` | 6.1.8 (EF Core 10) | 7.1.2 (EF Core 11 line), 8.0.0 | `[6.1.8, 9.0.0)` |
  | Everything else | latest stable | — | next major |

  - Roslyn stays on 5.0.
  - EF Core and Npgsql EF Core are used only by the tests and stay on 10.x, because their 11.x versions require `net11.0`.
- **Notable upgrades:**
  - Generator.Equals 3.2.1 → 4.1.0
  - OpenTelemetry 1.12 → 1.21 (fixes a moderate advisory in `OpenTelemetry.Api` 1.12.0)
  - Testcontainers 4.17
  - Npgsql 10
  - MongoDB.Driver 3.14
  - AWS SDK 4.1
  - Confluent.Kafka 2.16
  - Roslyn 4.11 → 5.0
- **Generator.Equals v4 compatibility:** every property that its new GE001 warning flags now declares its equality explicitly.
  - Upgrading from v3 to v4 changed no equality semantics: v3 and v4 compare the same members with the same comparers for all 15 types.
  - `[DefaultEquality]` on `EvDbEvent.Payload`, `EvDbEvent.TelemetryContext`, `EvDbMessage.Payload` and `EvDbMessage.TelemetryContext`.
    These are named-type structs with their own content-based `IEquatable`. GE001 flags them only because they implement `IEnumerable<byte>`. The attribute changes no behaviour.
  - `[OrderedEquality]` on the array members; see Breaking.
  - v4 also generates a nested `EqualityComparer` and an `Inequalities(x, y)` method on every `[Equatable]` type, which reports which members differ.

### Compatibility for consumers on .NET 11

The packages target `net10.0` only, and .NET 11 applications consume them as they are. We verified this by restoring, building and running consumer apps against locally packed EvDb packages:

| Consumer | Adds | Result |
| --- | --- | --- |
| net10.0 + `EvDb.Core` | `Microsoft.Extensions.Hosting` 11.0.0 | clean (before the range change: NU1107, restore failed) |
| net10.0 + SNS sink | `Microsoft.Extensions.Caching.Memory` 11.0.0 | clean, runs (before: NU1107) |
| net10.0 + Postgres adapter | `Npgsql` 11.0.0 | clean (before: NU1107) |
| net11.0 + Postgres adapter | `Npgsql` 11.0.0, as EF Core 11 pulls in | clean (before: NU1608) |
| net11.0 + SqlServer adapter | `Microsoft.Data.SqlClient` 7.1.1, as EF Core 11 pulls in | clean of EvDb conflicts (before: NU1608) |
| ASP.NET Core / console / worker on net11.0 + `EvDb.Core` | — | clean. The Microsoft.Extensions abstractions load from the .NET 11 shared framework (11.0.0) |

- **SqlClient 7.1.1 vulnerability:** 7.1.1, the version EF Core 11 references, pulls in `System.Security.Cryptography.Pkcs` 9.0.18, which has known moderate and high severity advisories. This comes from SqlClient, not EvDb. SqlClient 7.1.2, which we tested, restores without advisories.
- **Runtime async (.NET 11):** EvDb's own async methods are compiled for `net10.0` as classic state machines, and they stay that way on .NET 11. Runtime async is decided at compile time, and even a `net11.0` project needs `<Features>runtime-async=on</Features>`.
  What consumers still get: the .NET 11 libraries already use it, and code our source generator emits is compiled in the consumer's project, so it follows their setting.
  Multi-targeting is deferred to .NET 12.

### Removed

- **Package references that are now built into .NET 10 or the SDK, or were unused:**
  - `Microsoft.SourceLink.GitHub` (SourceLink is built into the SDK)
  - `System.Linq.Async` (`System.Linq.AsyncEnumerable` is part of the .NET 10 BCL)
  - `System.Text.Json` (in the shared framework)
  - `System.Threading.Tasks.Dataflow` (in the shared framework)
  - `Microsoft.Extensions.Caching.Memory`, from the web API test hosts
  - `System.Data.SqlClient`, which was unused
- **Dead internal source-generator helpers** `ToSyntaxNode` and `ToType(Compilation)`. They triggered analyzer warning RS1039.
- **Test, demo and benchmark projects are no longer published to NuGet.** Every release used to publish these packages:
  - `MongoDbPaternsBenchmark`
  - `EvDb.DemoWebApi`
  - `EvDb.StressTestsConsole`
  - `EvDb.StressTestsWebApi`
  - `EvDb.StructuresValidation.Abstractions`, `.Repositories`, `.Services` and `.WebApi`

  `Tests/Directory.Build.props` and `Benchmarks/Directory.Build.props` set `IsPackable` to `false` for every project in those folders, including future ones. Their versions up to 4.0.26 (495 in all) are still listed on nuget.org. [`scripts/unlist-non-library-packages.sh`](scripts/unlist-non-library-packages.sh) unlists them.
  - Without arguments it is a dry run that only lists what it would unlist.
  - With `--apply` it unlists, using a key with the "Unlist package" scope from the `NUGET_API_KEY` environment variable.
  - It skips versions that are already unlisted and waits out rate limits, so it can be re-run.

### Added

- **`Tests/EvDb.SourceGenerator.Tests`:** an in-process test harness for the source generators.
  - Uses the Roslyn `CSharpGeneratorDriver`, so you can step through generator code in the debugger.
  - Verifies that the generated code compiles.
  - Snapshot-tests the generated output with Verify (`*.verified.cs`).
- **VS Code C# environment:**
  - Recommended extensions (C# Dev Kit).
  - Settings.
  - Build, test, generator and database tasks.
  - A debugger attach configuration.
- **CI runs the source generator tests.**
- **`global.net10.json`:** an SDK pin template, `10.0.100` with `latestFeature` roll-forward. `global.net8.json` and `global.net9.json` were removed.
- **Draft design: one round trip per save** (`docs/superpowers/specs/2026-11-29-batched-stream-store-design.md`). For consideration only; not approved or planned.

### Fixed

All the bugs below were already on `main`. The first three surfaced while running every suite repeatedly in full parallel runs.

- **SqlServer and Postgres saves are atomic.** `StoreAsync` opened its connection *before* creating its `TransactionScope`. A connection enlists only in the transaction that is ambient when it opens, so without a caller transaction the scope covered nothing: events and outbox messages committed separately. If the outbox write failed, the events stayed committed and their messages were lost.
  - The connection now opens inside the scope.
  - Each save without a caller transaction now runs in a local database transaction (begin and commit), and the adapter's 5 s transaction timeout now applies to it.
  - Saves inside a caller's `TransactionScope` behave as before.
  - MongoDB was not affected; it already used a session transaction.
- **`StoreAsync` no longer hangs when opening a connection fails.** The connection retry loop never incremented its retry counter.
  - SqlServer retried *any* open failure forever, with no delay. The process sat at full CPU while the database was idle.
  - One trigger: a save inside a caller `TransactionScope` that had already timed out.
  - Postgres retried "too many connections" (`53300`) forever.
  - Now:
    - the counter increments, so the retry limit and back-off apply as designed;
    - a connection whose open failed is disposed;
    - nothing is retried once the ambient transaction is aborted, because no retry can succeed.
- **SqlServer no longer runs a save's commands concurrently on one connection.** The events insert and the outbox inserts for each shard ran at the same time on one `SqlConnection`. That relies on MARS, which is not thread-safe, and it intermittently failed with "The connection is broken and recovery is not possible".
  - Commands now run one after another, as they already did for Postgres. The server ran them one at a time anyway.
  - `MultipleActiveResultSets=True` is no longer required in SqlServer connection strings.
- **Outbox transformers are chained, and each message is stored once.** With two or more `IEvDbOutboxTransformer`s registered, every outbox message was stored once *per transformer*, and each copy was transformed by only one of them. SqlServer, Postgres and MongoDB were affected (`GroupByShards`).
  - Now the transformers run as a pipeline, in registration order: each one receives the payload the previous one returned.
  - With a single transformer, or none, nothing changes.
  - The Testing store adapter still ignores transformers, as before.

### Infrastructure

- **CI (`dotnet-tests.yml`, `dotnet-version-deployment.yml`) uses .NET SDK `10.0.x`.**
- **Version and NuGet workflow (`dotnet-version-deployment.yml`) fixed and hardened.** Its first run after the .NET 10 merge failed at checkout: the `CI_PAT` secret it used had expired.
  - Checkout and the version push use the built-in `GITHUB_TOKEN` (`contents: write`). No personal token is needed.
  - A major increment now resets minor and patch (`4.0.26` → `5.0.0`), and a minor increment resets patch (`4.0.26` → `4.1.0`), as with the move to 4.0. Before, a major increment gave `5.0.26`.
  - **A major (or minor) increment is now requested on purpose, for one release only.** `<VersionIncrement>` in `Directory.Build.props`, next to `<Version>`, says what the next release increments: `patch` (the default), `minor` or `major`. Set it in the PR that needs it.
    - After incrementing, the workflow resets it to `patch` in the same `[skip ci] Increment Version` commit, so a major increment is never left over for the next release.
    - This release sets it to `major`, which makes it 5.0.0.
    - A commit message starting with `[MINOR]` (with squash merges, the PR title) still turns a patch into a minor increment for that release.
    - The `[MAJOR]` commit prefix is no longer honoured, so a copied PR title cannot cause a major release. The run logs a warning instead.
  - Manual runs (`workflow_dispatch`) take an `increment` input and a `dry_run` input.
    - `increment` defaults to `setting`, which uses `<VersionIncrement>`. `patch`, `minor` or `major` override it for that run and leave the setting unchanged.
    - A dry run builds the packages and checks the NuGet key, but publishes, commits and tags nothing.
  - The version is committed and tagged only after the packages are pushed. A failed run leaves `main` unchanged, and re-running it publishes the same version. Before, the version was committed first, so a failed publish still consumed a version number.
  - A new step checks `NUGET_API_KEY` with NuGet.org before publishing, and fails with a clear message when the key is rejected. NuGet.org keys expire after at most 365 days.
  - The commit message reaches the script through an environment variable, not `${{ }}` interpolation, so it cannot inject shell commands.
  - Runs are serialised, so two quick merges cannot compute the same version.
- **LocalStack is pinned to `localstack/localstack:3.8`** in CI and in the `docker/localstack` and `docker/kafka-connect-loaclstack` compose files. `latest` now needs a `LOCALSTACK_AUTH_TOKEN`: without one it exits with code 55 ("License activation failed"). In CI the service container then fails to start, and the job fails before running any test. 3.8 is the community image the sink tests were verified against.
- **Integration tests no longer exhaust Linux inotify instances.** Tests build hosts and configurations and never dispose them. Every JSON file loaded with reload-on-change keeps a `FileSystemWatcher`, which on Linux holds an inotify instance. GitHub runners allow 128 per user, and the Postgres suite failed with "The configured user limit (128) on the number of inotify instances has been reached". macOS doesn't use inotify, so this never showed locally.
  - `StoreAdapterHelper.GetConnectionString` reads `appsettings.json` without reload-on-change.
  - A module initializer in the integration test assembly sets `DOTNET_USE_POLLING_FILE_WATCHER=true`, so the remaining watchers poll instead.
- **Local and CI Postgres use `postgres:latest` (currently PostgreSQL 19).**
  - Postgres 18 and later store data in `/var/lib/postgresql/<major>/docker` and refuse to start with a volume mounted at the old `/var/lib/postgresql/data` path. The local compose file now mounts the volume at `/var/lib/postgresql`.
  - If you have an old local volume, recreate it with `docker compose down -v` in `docker/DBs`.
- **Benchmark Dockerfile** uses the `10.0` runtime and SDK images and copies `Directory.Packages.props`.
- **Testcontainers 4.17 API changes in integration tests:** the image is now passed to the `ContainerBuilder` constructor, and `UntilPortIsAvailable` became `UntilInternalTcpPortIsAvailable`.
- **OpenTelemetry SqlClient instrumentation 1.21:** the removed `SetDbStatementFor*` options were dropped. Sanitized statement text is recorded by default.
- **Integration tests no longer leak an `ActivityListener`:** the AWS and Kafka `SinkMessages_WithTelemetry_Succeed` tests now dispose it. The leaked listener kept EvDb's trace sources sampled for the rest of the run, so in a full run the `Stream_Outbox_Succeed` OTel tests stored EvDb's own trace context and failed. CI never showed this because it doesn't run the sink tests.
- **Stress tests now run alone, as intended:** they used `[Collection("Stress")]`, which doesn't match the `"stress"` collection definition (`DisableParallelization = true`) because xUnit compares names case-sensitively, so they ran in parallel with everything else. In a full run, `SqlServerStressTests.StreamFactory_Stress_Succeed` grew from 5 s to past its 30 s timeout. Teardown then dropped its tables while its workers were still running (`Invalid object name ..._events`).
- **OTel tests are robust to other listeners in the process:** `ActivitySource.AddActivityListener` is process-wide.
  - `Stream_Outbox_Succeed` now checks that the stored telemetry context belongs to the test's trace (same trace id), instead of comparing the whole context. When anything listens to EvDb's sources, the stored span is EvDb's own child span, and that is correct too.
  - The AWS and Kafka `SinkMessages_WithTelemetry_Succeed` tests record only activities in their own trace, or linked to it (`OtelTestHelpers.BelongsToTrace`). Sink publish activities reach the producer's trace through a link.
- **New SqlServer and Postgres transaction tests:**
  - `Stream_Store_Is_Atomic_When_Outbox_Fails`: an outbox transformer that throws must roll back the events.
  - `Stream_Store_In_TimedOut_Tx_Fails_Fast`: a save inside a timed-out caller transaction must fail within seconds.
  - Both failed before the fixes above.
  - The test helpers `ChooseStoreAdapter` and `CreateFactory` accept outbox transformers.
- **Known local issue:** `mongo:8` doesn't start on Docker Desktop VMs running Linux kernel 6.19 through 7.0.13 (MongoDB SERVER-121912). Update Docker Desktop to get a newer kernel. CI is not affected.

### Verified

| Suite | net8.0 (before) | net10.0 (after) |
| --- | --- | --- |
| Unit tests | 38 passed, 4 skipped | 45 passed, 4 skipped (adds 5 equality tests and 2 outbox transformer tests) |
| Source generator tests | 5 passed | 5 passed (Debug and Release, snapshots unchanged) |
| Integration: Postgres / SqlServer / MongoDB | 29 / 29 / 28 passed | 29 / 29 / 28 passed |
| Integration: `:stress` and `:otel` (all three DBs) | not run | 9 passed |
| Integration on PostgreSQL 19 (`postgres:latest`) | not run | 32 passed (compose with volume, and CI-style) |
| With Microsoft.Extensions 11.0.0 + Npgsql 11.0.0 | — | unit 43 passed; integration 95 passed (all DBs, incl. stress and otel) |
| With SqlClient 7.1.2 and 8.0.0 | — | SqlServer 32 passed with each (incl. stress and otel) |
| Build with SDK 11.0.100 (no `global.json`) | — | 0 errors; unit and generator tests pass |
| Known vulnerabilities (including transitive packages) | 1 moderate | none |
| Whole solution, 3 consecutive full runs (all DBs, sinks, stress and OTel in one run, hang guard 5 min) | `main`: OTel and stress failed every run; "connection is broken" in 1 of 5 | each run: generator 5, unit 43 (4 skipped), integration 155 passed (1 skipped); 0 failed, no hang |
