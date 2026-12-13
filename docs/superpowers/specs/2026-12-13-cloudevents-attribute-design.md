# EvDb 6.0.0: CloudEvents-ready outbox (design)

Date: 2026-12-13. Status: draft for approval. Baseline: CloudEvents v1.0.2 (`specversion` "1.0"), Debezium 3.7.

## 1. Intent

EvDb users should be able to publish outbox messages as CloudEvents through **stock Debezium**: the outbox `EventRouter`, `InsertHeader` and no custom Java. Today that fails for three reasons:

- The CloudEvents `type` (`com.my-comp.wallet.deposit`) has to be concatenated from several values, and Debezium can't concatenate columns.
- Trace data sits inside one JSON blob (`telemetry_context`), and Debezium can't copy a JSON field into a header.
- The `datacontenttype` value is not a media type.

The fix is to store every CloudEvents attribute as one ready-made column, so Debezium only copies columns to headers. This is a **breaking major release (6.0.0)**. The changelog tells users the release exists for CloudEvents compatibility and that it is mostly not backward compatible.

CloudEvents are derived **only from outbox messages, never from events**. The `evdb-cloudevents` skill (in `plugins/evdb-cloudevents`) already teaches this.

## 2. Goals, non-goals, anti-goals

**Goals**

- An optional `[EvDbCloudEvent]` attribute on the stream factory. When it is present, the outbox stores the full CloudEvents type and the spec version on each row.
- The trace split: the trace data moves into separate columns in both the events table and the outbox tables.
- `serialize_type` holds a real media type, so it doubles as `datacontenttype`.
- An end-to-end proof: a Postgres outbox goes through Debezium to Kafka, and the message arrives with CloudEvents `ce_*` headers.

**Non-goals**

- Partition key: Debezium's config chooses `stream_id` or `channel`, so it's not part of the attribute.
- A data migration tool. 6.0.0 needs a fresh schema or a manual migration; the changelog gives the DDL.
- A CloudEvents publisher inside the built-in Kafka, SNS and SQS sinks. The skill's route A, a custom publisher, covers that.
- Reading 5.x rows. Old `json-default` and `telemetry_context` values are not supported.
- `tracestate`, which is dropped.
- MongoDB with Debezium. The Mongo adapter gets the same columns and fields, but the sample and integration test cover Postgres only.

**Anti-goals** (failure even if it "works")

- Without the attribute, behaviour changes beyond the trace split (D7), the media-type value (D8) and the sinks forwarding the stored baggage (D14).
- Any path into the outbox stores the short message type on a `[EvDbCloudEvent]` factory.
- Baggage is lost.

## 3. Decisions made with the user

| # | Decision |
|---|----------|
| D1 | Major version: `<VersionIncrement>major</VersionIncrement>` gives 6.0.0. The changelog gets a breaking-change notice about CloudEvents compatibility. |
| D2 | The attribute goes on the **stream factory**, with the domain as its first positional argument. |
| D3 | `CloudEventDomainFormatter { Keep, Reverse }`, default `Keep`. `Reverse` flips the dot-separated segments, so `"my-comp.com"` becomes `com.my-comp`. |
| D4 | `CloudEventTypeBehavior { None, WithStreamType }`, default `WithStreamType`. The type is `domain[.streamType].messageType`. The earlier `IncludeStreamType` bool is dropped because the enum already covers it. |
| D5 | `SpecVersion` is optional and defaults to `"1.0"`, the baseline. |
| D6 | No partition key on the attribute. |
| D7 | Trace: `telemetry_context` is replaced by `traceparent` and `baggage` columns in the events table **and** the outbox tables. `tracestate` is dropped. This applies with or without the attribute. |
| D8 | `serialize_type` holds a media type for everyone. The default serializer writes `application/json`. In code, `json` (any case) is also accepted and normalised to `application/json`. The database only ever holds the full media type, and `json-default` is no longer written or read. |
| D9 | There's no `content_type` column. `serialize_type` *is* the `datacontenttype`. |
| D10 | Approach B: the generator emits the CloudEvents settings once, and `EvDbOutboxContextBase.Append` builds the type (see section 4). |
| D11 | Tests cover: no attribute; every attribute variation, as generator snapshots and unit tests; an integration test (Postgres to Debezium to Kafka); and a sample app with Debezium pushing to Kafka. |
| D12 | The attribute is named `EvDbCloudEvent` (`EvDbCloudEventAttribute`). That avoids an ambiguous-reference clash with the CloudEvents SDK's `CloudNative.CloudEvents.CloudEventAttribute`, and it matches the library's other attributes. |
| D13 | Reading by type: the generator emits each stored message type as a constant on each outbox (section 5.2, item 5), and filters use those constants. |
| D14 | The sinks (Kafka, SNS, SQS) forward the **stored** baggage instead of today's empty one, and keep linking the publish span to the stored `traceparent`. This changes sink behaviour with or without the attribute. |

## 4. Approaches considered

| Approach | What it does | Trade-off | Verdict |
|----------|--------------|-----------|---------|
| A. The generator writes the full type as a constant | Each generated typed `Append(TMessage)` passes `"com.my-comp.wallet.deposit"` to the base. | No runtime cost. But the generated untyped `Append(payload, channel, shard)` ([EvDbOutboxGenerator.cs:183](../../../EvDb.SourceGenerator/Generators/EvDbOutboxGenerator.cs)), and any future path, must remember to pass the type or it silently stores the short name. | Rejected |
| **B. The generator emits the settings and the base builds the type** | The generator validates the attribute at compile time and computes the full prefix (`com.my-comp.wallet`). It emits one settings value on the generated outbox, and the base `Append` builds `prefix + "." + PayloadType`. | One string concat per message. Every path is covered by construction, and the rule lives in one tested method. | **Chosen** |
| C. Runtime reflection | The base reads the attribute by reflection. | Moves validation from compile time to runtime, which is against the request to do it in the generator. | Rejected |

## 5. Design

### 5.1 Public API (EvDb.Abstractions)

```csharp
namespace EvDb.Core;

public enum CloudEventDomainFormatter { Keep, Reverse }
public enum CloudEventTypeBehavior { WithStreamType, None }   // WithStreamType = 0 = default

[AttributeUsage(AttributeTargets.Class, AllowMultiple = false, Inherited = false)]
public sealed class EvDbCloudEventAttribute : Attribute
{
    public EvDbCloudEventAttribute(string domain,
                               CloudEventDomainFormatter domainFormat = CloudEventDomainFormatter.Keep) { … }
    public string Domain { get; }
    public CloudEventDomainFormatter DomainFormat { get; }
    public CloudEventTypeBehavior TypeBehavior { get; init; } = CloudEventTypeBehavior.WithStreamType;
    public string SpecVersion { get; init; } = "1.0";
}
```

Usage: `[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse, TypeBehavior = CloudEventTypeBehavior.None, SpecVersion = "1.0")]`.

Optional positional parameters can't come in any order. So `DomainFormat` is positional (as the user wrote it), and the rest are named properties. *Builder's call:* the spelling is `TypeBehavior = …`; it could also be positional if preferred.

### 5.2 Generator (EvDb.SourceGenerator)

When the stream factory carries `[EvDbCloudEvent]`:

1. **Validate at compile time**, reporting each problem as a diagnostic error (new IDs in the existing diagnostics list):
   - `Domain` is not empty and matches the message-type alphabet `^[a-zA-Z][a-zA-Z0-9_\.\-@#]*$`, with no leading, trailing or doubled dots;
   - `SpecVersion` is not empty;
   - with `WithStreamType`, the stream type must also fit that alphabet. Stream types allow `/` and `:`, which `EvDbMessageTypeName` rejects.
2. **Compute the prefix**: apply `Reverse` to the domain, then append `.{streamType}` when `WithStreamType`.
3. **Emit** a settings value on the generated outbox context, e.g. `protected override EvDbCloudEventSettings? CloudEventSettings => new("com.my-comp.wallet", "1.0");`.
4. **Warning diagnostic** when a message attached to this outbox already starts with the computed prefix, e.g. `[EvDbDefineMessagePayload("com.my-comp.wallet.deposit")]`. It would otherwise be double-prefixed. The fix is to use the short name (`deposit`).
5. **Emit the stored message types as constants** on the generated outbox, one per attached message, e.g. `WalletOutbox.MessageTypes.Deposit = "com.my-comp.wallet.deposit"`. Readers pass these to `EvDbMessageFilter.AddMessageType(...)` instead of the message class's short `PAYLOAD_TYPE`. A test checks that each constant equals what `Append` stores. *My call:* the constants are emitted with or without the attribute (without it they equal the short names), so filter code looks the same either way. That adds API but changes no behaviour.

The outbox reaches its stream factory through `[EvDbOutbox<TStreamFactory, TShards>]`, so the outbox generator reads the attribute from `TStreamFactory`. The type is built per factory, so one message class attached to two factories gets two full types, one per stream type.

Without the attribute, the generator emits nothing new (`CloudEventSettings` stays `null`).

### 5.3 Runtime (EvDb.Core)

- `EvDbCloudEventSettings` is a `readonly record struct (string TypePrefix, string SpecVersion)`.
- `EvDbOutboxContextBase`:
  - has `protected virtual EvDbCloudEventSettings? CloudEventSettings => null;`;
  - in `Append`, uses `messageType = settings is null ? payload.PayloadType : new EvDbMessageTypeName($"{settings.TypePrefix}.{payload.PayloadType}")` and `specVersion = settings?.SpecVersion`;
  - **normalises the media type**: `serializer?.SerializerType ?? "application/json"`. It maps `json` (case-insensitive) to `application/json`, checks the result against a media-type grammar (`type/subtype[+suffix][; params]`), and throws on invalid input.
- `IEvDbOutboxSerializer`: `DefaultFormat` becomes `"application/json"`. The doc comment on `SerializerType` says it is a media type.

### 5.4 Data model

| Change | Events | Outbox (per shard) | Attribute needed |
|--------|--------|--------------------|------------------|
| Remove `telemetry_context` | ✔ | ✔ | no |
| Add `traceparent` (W3C `traceparent`; nullable) | ✔ | ✔ | no |
| Add `baggage` (W3C `baggage` header string; nullable) | ✔ | ✔ | no |
| Add `spec_version` (nullable; null without attribute) | — | ✔ | yes |
| `serialize_type` holds a media type | — | ✔ | no |
| `message_type` holds the full CloudEvents type | — | ✔ | yes |

- **Column names.** `traceparent` and `baggage` follow the W3C names exactly, and the projection names are chosen so that snake_case produces them. *Builder's call:* the C# properties are `TraceParent` and `Baggage`, and `EvDbStoreNames` maps them to the names above.
- **Types (builder's call).**
  - `traceparent`: Postgres `VARCHAR(128)`, SQL Server `VARCHAR(128)`. Version 00 is 55 characters, and the extra room is for future versions.
  - `baggage`: Postgres `TEXT`, SQL Server `NVARCHAR(MAX)`. W3C allows up to 8192 bytes.
  - `spec_version`: `VARCHAR(16)`.
  - MongoDB: string fields.
- **Entities.**
  - `EvDbEvent`, `EvDbEventRecord`, `EvDbMessage`, `EvDbMessageRecord` and `IEvDbEventMeta` replace `TelemetryContext` (`EvDbTelemetryContextName`) with `TraceParent` and `Baggage`.
  - `EvDbMessage` and `EvDbMessageRecord` gain `SpecVersion`.
  - `EvDbTelemetryContextName` and its Dapper mapper are removed.
- **Telemetry.** `TelemetryPropagatorExtensions` is rewritten around the two values:
  - writing: the W3C propagator fills `traceparent` and `baggage`, and ignores `tracestate`;
  - reading: it rebuilds an `ActivityContext` plus `Baggage`.
  The sinks (Kafka, SNS, SQS) and `EvDbMessagesSinkProcessor` switch to the new pair. Today each sink injects `Baggage.Create()`, which is always empty ([EvDbSinkProviderKafka.cs](../../../Sinks/Kafka/EvDb.Sinks.EvDbSinkKafka/EvDbSinkProviderKafka.cs), lines 37–65). From 6.0.0 they inject the message's **stored** baggage (D14). The `traceparent` header stays the sink's own publish span, which links to the stored context. Each sink gets a test asserting that the stored baggage arrives on the wire.
- **Each adapter** updates its DDL (Postgres and SQL Server admin scripts, including the SQL Server TVPs `EventsTableType` and `OutboxTableType` and the `InsertEventsBatch_*` and `InsertOutboxBatch_*` procedures), its insert parameters, query projections and readers. Also MongoDB's BSON mapping and the Testing adapter. MongoDB stores a JSON payload as a readable BSON document only when `serialize_type` is a JSON media type (`application/json` or `*/*+json`), instead of checking for `json-default`.

### 5.5 Debezium mapping (what this enables)

`table.fields.additional.placement`:

```text
id:header:ce_id,
stream_type:header:ce_source,
message_type:header:ce_type,
stream_id:header:ce_subject,
captured_at:header:ce_time,
spec_version:header:ce_specversion,
serialize_type:header:content-type,
traceparent:header:ce_traceparent,
baggage:header:baggage,
event_type:header:ce_evdbeventtype,
channel:header:ce_evdbchannel
```

This removes the `InsertHeader` transforms for `ce_specversion` and `content-type`. The Kafka key, set by `table.field.event.key`, is `stream_id` or `channel`, as the user configures it. `ce_time` must be an RFC 3339 string. Debezium's default temporal handling emits `timestamptz` as an ISO-8601 string, which the integration test asserts. If it doesn't hold, the builder adds the needed converter setting to the sample and the skill.

## 6. Testing

1. **Generator snapshots** (`Tests/EvDb.SourceGenerator.Tests`, Verify):
   - no attribute (the snapshot shows no settings override);
   - `Keep` with `WithStreamType`, `Keep` with `None`, `Reverse` with `WithStreamType`, `Reverse` with `None`;
   - a custom `SpecVersion`;
   - every diagnostic: bad domain, empty spec version, a stream type with `:` or `/` under `WithStreamType`, the double-prefix warning.
2. **Unit tests** (`Tests/EvDb.UnitTests`):
   - building the type in `Append`, for every path (typed, untyped, and with a channel and shard);
   - normalising the media type: `json`, `JSON`, `application/json`, `application/vnd.x+json`, `application/json; profile=a`, and invalid values that throw;
   - the trace pair round-tripping, with baggage preserved and `tracestate` absent;
   - `SpecVersion` is null without the attribute.
3. **Store integration tests** (`Tests/EvDb.IntegrationTests`, Testcontainers): existing outbox and event round-trip tests on Postgres, SQL Server and MongoDB, updated for the new columns, plus a `[EvDbCloudEvent]` stream that checks `message_type`, `spec_version` and `serialize_type` as stored.
4. **Debezium end-to-end** (new integration test):
   - Testcontainers runs Postgres with `wal_level=logical`, Kafka, and Debezium Connect 3.7;
   - the test registers the connector from section 5.5, appends events to a `[EvDbCloudEvent]` stream, consumes the topic, and asserts each `ce_*` header, the `content-type`, `baggage`, the key and the payload;
   - a second run without the attribute asserts the short `message_type` and an absent `ce_specversion`.
5. **Sample app** (under `Samples/`): a small app plus a `docker-compose` (Postgres, Kafka, Debezium Connect, connector JSON). A README gives the `kcat` command that shows the CloudEvents headers.

## 7. Release and docs

- `Directory.Build.props`: `<VersionIncrement>major</VersionIncrement>`.
- `CHANGELOG.md`:
  - a `[6.0.0]` section that opens with **Breaking: CloudEvents compatibility**;
  - it lists D7, D8 and the new attribute, plus the DDL for existing stores (drop `telemetry_context`; add `traceparent`, `baggage`, `spec_version`; re-create the SQL Server TVPs and procedures);
  - it notes that 5.x rows aren't readable as-is;
  - the unreleased 5.1.0 content (event headers and fixes) folds into 6.0.0.
- The `evdb-cloudevents` skill, `route-debezium.md` and `route-sink-publisher.md` change to use the attribute and the new columns. The Debezium route stops being "untested", and its known gaps (static `content-type`, no `traceparent`) are removed.
- `docs/cloudevents-gap-analysis.md` is updated or removed (outdated: it still lists events as an optional source).

## 8. Calls made after the builder check

- **`message_type` width.** The full type is longer than a short name. The column is `VARCHAR(150)` in Postgres and `NVARCHAR(100)` in SQL Server, and it is part of the primary key. Widen it to 255 in both, after checking the SQL Server key-size limit (900 bytes clustered / 1700 bytes non-clustered). If the limit is exceeded, the SQL Server column goes to `VARCHAR(255)` (ASCII-only names already fit that alphabet).
- **In-repo serializers** whose `SerializerType` isn't a media type (`"Prefix"`, `nameof(EmbeddedSchemaSerializer)`) are changed to vendor media types such as `application/vnd.evdb.prefix+json`.
- **Null headers from Debezium.** If `table.fields.additional.placement` emits a header for a null column, the sample and the skill use a separate connector config for streams without the attribute, one that leaves out the `spec_version` mapping. A null `traceparent` or `baggage` header is acceptable: these are tracing hints, and consumers ignore an empty one. The end-to-end test asserts whatever Debezium 3.7 actually does, and the skill documents it.

## 9. Left to the builder

- The order of the work. Suggested: entities and telemetry, then adapters, then the media type, then the attribute and generator, then the sample and the Debezium test.
- Diagnostic IDs and wording.
- How the Debezium Testcontainers setup is built (a generic container for `quay.io/debezium/connect`).
- The exact Debezium temporal settings that make `captured_at` RFC 3339.
