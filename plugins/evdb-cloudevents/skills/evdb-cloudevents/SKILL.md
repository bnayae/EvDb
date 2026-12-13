---
name: evdb-cloudevents
description: Use when a project built on the EvDb event-sourcing framework (C#, EvDb.Core / EvDb.Sinks) needs to publish or consume CloudEvents (CNCF), configure Kafka, HTTP, SNS/SQS or Debezium to emit CloudEvents from the EvDb outbox, map EvDb messages to CloudEvents attributes (id, source, type, specversion, subject, time, datacontenttype, partitionkey, traceparent, extensions), or asks what a CloudEvents attribute means.
---

# EvDb → CloudEvents

## Overview

EvDb writes integration messages to an **outbox** table in the same transaction as the stream's events, then forwards them to a transport. **CloudEvents come only from outbox messages (`EvDbMessage`), never from stream events (`EvDbEvent`).**

- Events are the stream's private history.
- Messages are the published contract: the outbox projection chose to publish them, gave them a type and a channel, and serialized their payload.

Mapping events directly would leak internal schema and bypass the outbox's transactional guarantee.

Baseline: **CloudEvents v1.0.2, `specversion` `1.0`.** See [references/cloudevents-spec-baseline.md](references/cloudevents-spec-baseline.md) for the spec reference, the extensions, the bindings and the version check.

## Workflow

Follow these steps in order. Each one produces a visible result.

1. **Version check.** Run the check in `references/cloudevents-spec-baseline.md` once per session. Tell the user the result in one line: "baseline current", "newer patch", or "newer version, want to adapt?".
2. **Confirm the source is the outbox.** Find the project's `[EvDbOutbox<…>]` class and its `ProduceOutboxMessages` override. If the data the user wants to publish is only in an event, the fix is to **add a message** in the outbox projection (`outbox.Append(new XMessage(...))`), not to map the event.
3. **Collect the decisions** (see "Decisions to collect"). Ask for whatever the code doesn't already answer. Write each answer into the user's code as a named constant or option, never as a scattered literal. If you can't ask (a one-shot answer), use the default (for the domain, the placeholder `my-comp.com`) and list each placeholder at the end of the answer as an open decision.
4. **Show the mapping table** filled in with their values (see "Attribute mapping").
5. **Pick the route:** (A) a custom EvDb sink publisher, or (B) Debezium CDC on the outbox table. Use "Choosing a route", then open the matching reference file.
6. **Run the verification checklist** at the end.

## Decisions to collect

| Decision | Default to propose | Where it lives |
|---|---|---|
| `type` domain (the organization or product, e.g. `my-comp.com`) and its form: `CloudEventDomainFormatter.Reverse` (`my-comp.com` → `com.my-comp`) or `Keep`; whether the stream type is part of the type (`TypeBehavior`: `WithStreamType` (default) or `None`) | none: **ask**. It is the user's identity. | `[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]` on the stream factory (one per stream type) |
| Partition key strategy | `{StreamType}:{StreamId}` (per-aggregate order) | `PartitionKey` delegate. Alternatives: `Channel`, `StreamId`, or a value from the payload |
| `source` form | the stream type, bare: `wallet` (`SourceBase = ""`; the only form route B can emit). Absolute `https://{domain}/wallet` when events leave the organization (route A only). | `SourceBase` |
| Serializer → media type | `application/json` (the default serializer). A custom `IEvDbOutboxSerializer` returns its own media type from `SerializerType` (`application/avro`, `application/vnd.my-comp.x+json`); `json` is accepted and normalised. | the serializer itself; EvDb stores it in `serialize_type` |
| Extensions to emit | `evdbeventtype`, `evdbchannel` | `CloudEventExtensionName` constants |

## Attribute mapping

`m` is the `EvDbMessage`, `c` is `m.StreamCursor`. Storage columns are snake_case.

| CloudEvents | Req. | Value | Column (outbox) | Notes |
|---|---|---|---|---|
| `specversion` | ✔ | `m.SpecVersion` (`"1.0"` by default) | `spec_version` | **The CloudEvents spec version**, not a payload version. Set by `[EvDbCloudEvent(SpecVersion = …)]`. **Null on streams without the attribute**: use `"1.0"` on route A; on route B the header is then null (see `references/route-debezium.md`). |
| `id` | ✔ | `m.Id` | `id` | One per outbox row. Appending the same payload on two channels or shards creates **two rows with two ids**. Tell the user if consumers subscribe to more than one of those channels. |
| `source` | ✔ | `SourceBase + c.StreamType` → `wallet` | `stream_type` | A URI-reference. `source` + `id` must be unique; that holds because `id` is a fresh Guid. A relative reference is valid. The spec only *recommends* an absolute URI, for uniqueness across organizations, so propose an absolute one when events leave the organization. Never use `CapturedBy` (it holds an assembly name and version). |
| `type` | ✔ | `m.MessageType` as stored, on an `[EvDbCloudEvent]` stream: `{domain}.{StreamType}.{message}` → `com.my-comp.wallet.deposit` (`{domain}.{message}` with `TypeBehavior = None`) | `message_type` | The outbox composes it at append time (and the generator checks it at compile time), so neither route builds it. A stream **without** the attribute stores the short name (`deposit`): fix that by adding the attribute, not by prefixing in the mapper. Don't double-prefix a message type that already starts with the domain (warning `EvDb0022`). |
| `subject` | | `c.StreamId` | `stream_id` | The aggregate instance. |
| `time` | | `m.CapturedAt` | `captured_at` | RFC 3339. |
| `datacontenttype` | | `m.SerializeType` as is | `serialize_type` | It is already a media type: `application/json` for the default serializer, or whatever a custom `IEvDbOutboxSerializer` declared. No mapping table. A 5.x row still holding `json-default` must be migrated. |
| `data` / `data_base64` | | `(byte[])m.Payload` | `payload` (BYTEA / VARBINARY; BSON doc in Mongo) | JSON → inline JSON value (`data`). Anything else → bytes (`data_base64` in structured mode, the raw value in binary mode). |
| `partitionkey` (ext.) | | user strategy | e.g. `stream_type`+`stream_id` | Also use it as the Kafka key. |
| `traceparent` (ext.) | | `m.TraceParent` | `traceparent` | The **original** producer trace (W3C `traceparent`). Null when no `Activity` was current at append time. The flags may be `03` (.NET sets the random-trace-id flag). Never drop it. |
| `baggage` (**not** an attribute) | | `m.Baggage` | `baggage` | The W3C `baggage` header stored at append time (e.g. `tenant=t1`). Not part of the CloudEvents distributed-tracing extension, so it is a plain `baggage` header on both routes (Kafka header, HTTP request header), never `ce_baggage`. |
| `tracestate` | | none | — | EvDb does not store it; never emit it. |
| `sequence` (ext.) | optional | `c.Offset.ToString("D19")` | `offset` | Lexicographic order, per stream only. **Don't** set `sequencetype=Integer`: offsets are 64-bit. |
| `evdbeventtype` (ext.) | optional | `m.EventType` | `event_type` | The event that caused the message. |
| `evdbchannel` (ext.) | optional | `m.Channel` | `channel` | |
| `dataschema` | optional | none | — | EvDb has no schema registry concept. Set it only if the user has one. |
| — | — | `ShardName`, `StoredAt`, `CapturedBy` | | Not emitted. They are storage concerns. (`recordedtime` would fit `StoredAt`, but it is outside the v1.0.2 baseline.) |

**Property questions** ("what is `source`?"): answer from the attribute reference in `references/cloudevents-spec-baseline.md`. Give the anchor link, the type and constraints, what it means, and the EvDb row above. Fetch the anchor if they want the exact spec wording.

## Extension names: a validated named type

CloudEvents extension names must be `[a-z0-9]` and should be ≤ 20 characters. EvDb header keys and names don't follow these rules. Generate this type **in the user's code** (EvDb doesn't ship one), in the style of EvDb's named types such as `EvDbMessageId`:

```csharp
/// <summary>A CloudEvents extension attribute name: [a-z0-9]{1,20}, not a reserved context attribute.</summary>
public readonly record struct CloudEventExtensionName
{
    private static readonly HashSet<string> Reserved = new(StringComparer.Ordinal)
    { "specversion", "id", "source", "type", "datacontenttype", "dataschema", "subject", "time", "data", "data_base64" };

    public string Value { get; }

    public CloudEventExtensionName(string value)
    {
        if (string.IsNullOrEmpty(value) || value.Length > 20 || !value.All(ch => ch is >= 'a' and <= 'z' or >= '0' and <= '9'))
            throw new ArgumentException($"'{value}' is not a valid CloudEvents extension name ([a-z0-9], 1-20 chars).", nameof(value));
        if (Reserved.Contains(value))
            throw new ArgumentException($"'{value}' is a reserved CloudEvents attribute.", nameof(value));
        Value = value;
    }

    public static readonly CloudEventExtensionName EvDbEventType = new("evdbeventtype");
    public static readonly CloudEventExtensionName EvDbChannel = new("evdbchannel");

    public static implicit operator string(CloudEventExtensionName n) => n.Value;
    public override string ToString() => Value;
}
```

## Choosing a route

| | **A. Custom sink publisher** ([route-sink-publisher.md](references/route-sink-publisher.md)) | **B. Debezium CDC** ([route-debezium.md](references/route-debezium.md)) |
|---|---|---|
| Transports | Kafka, HTTP, anything with a CloudEvents binding | Kafka (Kafka Connect) |
| Full mapping above | ✔ (including an absolute `source`, any partition key) | ✔ for `[EvDbCloudEvent]` streams, verified end to end: `type`, `specversion`, `datacontenttype`, `traceparent` and `baggage` come from columns. Limits: `source` is the bare stream type, the Kafka key is one column, and streams without the attribute need a separate connector config |
| Runs in | the app (EvDb sink host) | Kafka Connect (stock Debezium, no custom code) |
| Choose when | the default; when tracing matters; non-Kafka transports | the platform standard is CDC, or the app must not publish |

**Never run both on the same outbox shard.** Every message would be published twice.

**Keep the routes identical on the wire.** Route B can emit only the bare stream type as `source` (which is the default) and a single column as the key (`stream_id`). When a project uses route B, or may move between routes, keep `SourceBase = ""` and set `PartitionKey = m => m.StreamCursor.StreamId` in route A. A change of `source` breaks consumers' `source`+`id` de-duplication and their source filters. The type is the same on both routes because both copy the stored `message_type`. `baggage` is the plain W3C header on both.

## Limits (what EvDb does not do today)

- **The built-in sinks** (`SendToKafka`, `SendToSNS`, `SendToSQS`) emit the raw `EvDbMessageRecord` JSON (with `traceParent`, `baggage` and `specVersion` properties), **not CloudEvents**. Use route A or B; don't post-process the built-in output.
- **CloudEvents compatibility is opt-in per stream.** `[EvDbCloudEvent]` on the stream factory is what stores the full `type` and `spec_version`. Available from EvDb 6.0.0; earlier versions have neither the attribute nor the `traceparent`, `baggage` and `spec_version` columns. A 5.x store must be migrated first (see the 6.0.0 changelog).
- **Filters need the generated constants.** On an `[EvDbCloudEvent]` stream the stored message type is the full type, so filter with `WalletOutbox.MessageTypes.Deposit`, not `"deposit"`.
- **Messages carry no headers.** Event headers (`IEvDbEventMeta.Headers`) are not copied into the outbox. If a header value must reach consumers as an extension, copy it into the **message payload** inside `ProduceOutboxMessages` (`meta.Headers`), then lift it out in the mapper. Tell the user this is a workaround.
- **No payload versioning.** A schema version belongs in `type` (`…deposit.v2`) or in `dataschema`. It never goes in `specversion`.

## Common mistakes

| Mistake | Fix |
|---|---|
| Mapping `EvDbEvent` (stream events) to CloudEvents | Add an outbox message and map the message. |
| `specversion` = the message or payload version | Always `"1.0"` on the baseline. Versions go in `type` or `dataschema`. |
| Prefix and stream name hard-coded per publisher (`$"com.acme.wallet.{type}"`) | Declare the domain once with `[EvDbCloudEvent]`; the outbox stores the composed type and publishers copy it. |
| Assuming the payload is JSON | Check `SerializeType`. Non-JSON goes as binary data with an explicit media type. |
| Dropping the trace columns, or reading `TelemetryContext` (removed in 6.0.0) | Emit `traceparent` from `TraceParent` and `baggage` from `Baggage`. There is no `tracestate`. |
| Prefixing the type in the mapper, or baking the CloudEvents type into the message name | Put `[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]` on the stream factory. |
| A `ContentTypes` map from `json-default`, or a static `content-type` | `serialize_type` is already the media type. Copy it. |
| Debezium `ce_specversion` header present but null | The stream has no `[EvDbCloudEvent]`. Add the attribute, or use a connector config without the `spec_version` mapping. |
| `source` = `CapturedBy`, a host name or a Debezium connector name | `source` = stream type (with an optional base URI). |
| Choosing the partition key silently | Ask. The default is `{StreamType}:{StreamId}`. |
| Kafka binary-mode headers named `id`, `type`, `time` | They need the `ce_` prefix (`ce_id`…). HTTP uses `ce-`. |
| `sequencetype=Integer` with 64-bit offsets | Omit `sequencetype`. |
| Making up spec wording | Fetch the anchor and quote it. |

## Verification checklist

- [ ] Version check reported. `specversion` is `1.0`, or the version the user explicitly adopted.
- [ ] Every CloudEvent comes from an `EvDbMessage`.
- [ ] The `[EvDbCloudEvent]` domain, the partition key strategy and `SourceBase` each live in one place in the user's code.
- [ ] A sample message checks out: `id`, `source`, `type`, `specversion` are non-empty; `time` is RFC 3339; extension names match `[a-z0-9]{1,20}`.
- [ ] JSON payloads arrive as inline `data` (not a base64 string), or as the raw value in binary mode.
- [ ] `traceparent` and `baggage` are present when an `Activity` (with baggage) was current at append time, and absent otherwise. That holds on both routes.
- [ ] `type` is the full CloudEvents type (`com.my-comp.wallet.deposit`), not the short message name.
- [ ] Only one publisher (route A or route B) reads each outbox shard.
