# Route B: Debezium CDC on the EvDb outbox → Kafka CloudEvents

Status: **verified end to end** with `quay.io/debezium/connect:3.7` against Postgres and Kafka (EvDb 6.0.0): stock Debezium, no custom code, no `InsertHeader` transform. The connector below is the one the integration test and the sample use. Only Postgres was run; SQL Server and MongoDB follow the same mapping but were not run.

- Sample (runnable, with `docker compose` and a `kcat` command): `Samples/EvDb.Samples.DebeziumCloudEvents` (its README), connector JSON `connector-postgres.json`.
- It needs `[EvDbCloudEvent]` on the stream factory (EvDb 6.0.0 or later): the attribute is what puts the full CloudEvents `type` in `message_type` and the spec version in `spec_version`.

## What the outbox gives Debezium

- **One table per shard**, named `{schema}.{storage-prefix}{shard}`. The prefix comes from the EvDb storage context, so **look up the real names** rather than guessing. Only outbox tables have a `serialize_type` column:

  ```sql
  SELECT table_schema, table_name FROM information_schema.columns WHERE column_name = 'serialize_type';
  ```

- Columns (snake_case): `id` (uuid), `stream_type`, `stream_id`, `offset`, `event_type`, `channel`, `message_type` (the full CloudEvents type on an `[EvDbCloudEvent]` stream), `serialize_type` (a media type, e.g. `application/json`), `traceparent`, `baggage`, `spec_version` (null without the attribute), `captured_by`, `captured_at` (timestamptz), `stored_at`, `payload`.
- `payload` is **binary** (`BYTEA` in Postgres, `VARBINARY(4000)` in SQL Server). For a JSON media type it holds UTF-8 JSON bytes, exactly as the serializer wrote them (with the default options, PascalCase: `{"Amount":100}`). In MongoDB, JSON payloads are stored as a BSON document.

## Why not Debezium's `CloudEventsConverter`

The converter (incubating, structured mode only) cannot produce this skill's mapping:

- its `source` is derived from the connector (`/debezium/postgresql/<topic.prefix>`), not from `stream_type`;
- its `type` is not taken from `message_type`;
- the payload is not a JSON string column.

Offer it only if the user accepts a Debezium-defined `source`.

## Recommended: CloudEvents binary mode built from headers

The outbox already holds every attribute in its own column, so `table.fields.additional.placement` turns each into a Kafka header. Mark the stream factory:

```csharp
[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]   // type = com.my-comp.{stream}.{message}, spec_version = 1.0
[EvDbStreamFactory<IWalletEvents, WalletOutbox>("wallet")]
public partial class WalletStreamFactory;
```

### PostgreSQL prerequisites

- `wal_level = logical` (needs a restart), and a connector user with `REPLICATION` plus `SELECT` on the outbox tables.
- A publication limited to the outbox tables. Either set `"publication.autocreate.mode": "filtered"` (the connector creates it from `table.include.list`; the outbox table must already exist), or let a DBA create it.
- The replica identity can stay at the default. EvDb only **inserts** outbox rows; it never updates or deletes them.
- Retention: the outbox keeps growing. Cleaning it up is the user's job, and deletes are filtered out by the router (`table.op.invalid.behavior`).
- Append only after the connector and its task are `RUNNING` and the replication slot is active (the sample waits for this before it appends).

### PostgreSQL connector (Kafka Connect JSON)

```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",
  "plugin.name": "pgoutput",
  "database.hostname": "<host>",
  "database.port": "5432",
  "database.user": "<replication-user>",
  "database.password": "${file:/secrets/evdb.properties:password}",
  "database.dbname": "<database>",
  "slot.name": "evdb_outbox",
  "publication.autocreate.mode": "filtered",
  "topic.prefix": "evdb",
  "table.include.list": "public.<outbox_table>",
  "tombstones.on.delete": "false",

  "transforms": "outbox",
  "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
  "transforms.outbox.table.field.event.id": "id",
  "transforms.outbox.table.field.event.key": "stream_id",
  "transforms.outbox.table.field.event.payload": "payload",
  "transforms.outbox.route.by.field": "channel",
  "transforms.outbox.table.fields.additional.placement": "id:header:ce_id,stream_type:header:ce_source,message_type:header:ce_type,stream_id:header:ce_subject,captured_at:header:ce_time,spec_version:header:ce_specversion,serialize_type:header:content-type,traceparent:header:ce_traceparent,baggage:header:baggage,event_type:header:ce_evdbeventtype,channel:header:ce_evdbchannel",

  "key.converter": "org.apache.kafka.connect.storage.StringConverter",
  "value.converter": "io.debezium.converters.BinaryDataConverter",
  "value.converter.delegate.converter.type": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.delegate.converter.type.schemas.enable": "false",
  "header.converter": "org.apache.kafka.connect.storage.StringConverter"
}
```

How each setting serves the mapping (all observed on the wire):

| Setting | CloudEvents result |
|---|---|
| `id:header:ce_id` | `ce_id`. The router also writes its own `id` header with the same value; consumers ignore it. |
| `stream_type:header:ce_source` | `ce_source=wallet`, a relative URI-reference. It can't become absolute without a custom SMT. |
| `message_type:header:ce_type` | `ce_type=com.my-comp.wallet.deposit`, composed by the outbox from the attribute. |
| `stream_id:header:ce_subject` | `ce_subject=<stream id>`. |
| `captured_at:header:ce_time` | `ce_time=2026-12-13T16:18:32.216514Z`: already RFC 3339 (UTC `Z`) with Debezium's default handling of `timestamptz`. No converter or temporal setting is needed. |
| `spec_version:header:ce_specversion` | `ce_specversion=1.0`. |
| `serialize_type:header:content-type` | `content-type=application/json` (the stored media type; it follows the serializer). |
| `traceparent:header:ce_traceparent` | `ce_traceparent=00-<32 hex>-<16 hex>-03`. The flags can be `03`; don't tell consumers to expect only `00` or `01`. |
| `baggage:header:baggage` | `baggage=tenant=t1`, forwarded as stored. It is the plain W3C header name, not `ce_baggage`. |
| `event_type`, `channel` | `ce_evdbeventtype`, `ce_evdbchannel`. |
| `table.field.event.key=stream_id` + `key.converter=StringConverter` | The Kafka key is exactly the stream id, i.e. the partition key strategy, per-aggregate order. `StringConverter` is **required**; without it the key is not a plain string. The router supports only one key column; use `channel` if the user chose channel partitioning. To also emit `ce_partitionkey`, add `stream_id:header:ce_partitionkey`. |
| `route.by.field=channel` | One topic per EvDb channel. With the default `route.topic.replacement` the topic is `outbox.event.<channel>`, e.g. `outbox.event.accounting`. |
| `BinaryDataConverter` | The Kafka value is the raw `payload` bytes, byte for byte what the serializer wrote: the binary-mode `data`. |
| `StringConverter` header converter | Plain UTF-8 header values, as the Kafka binding requires. |

Debezium adds headers of its own: `id` and `__debezium.context.connectorLogicalName`, `.taskId`, `.connectorName`, `.runId`. They are not CloudEvents attributes; consumers ignore them.

### Streams without `[EvDbCloudEvent]`

A stream without the attribute stores a null `spec_version`, and its `message_type` is the short name (`deposit`, not a CloudEvents type). With the mapping above, **`ce_specversion` is present with a null value** (not absent, not an empty string: the .NET Kafka client's `GetValueBytes()` returns `null`), and `ce_type` is the short name. Tell the user this stream is not CloudEvents-ready: add the attribute. If it must be streamed as it is, use a **separate connector** (its own `name` and `slot.name`) whose `additional.placement` omits `spec_version:header:ce_specversion`, and don't present its output as CloudEvents.

### Known limits (tell the user)

1. **`source` is the bare stream type** (`wallet`), a valid relative URI-reference. Making it absolute needs a custom SMT, or route A.
2. **One key column.** The Kafka key is a single column (`stream_id` or `channel`), not `{StreamType}:{StreamId}`.
3. **`baggage` is a plain header** (`baggage`, not `ce_baggage`); route A sends the same header. A null `traceparent` or `baggage` column (no `Activity` at append time) is expected to arrive as a header with a null value, by the same router behaviour observed for `spec_version`; this was not checked separately. Consumers should treat it as absent.
4. **The payload is the serializer's JSON as written** (PascalCase with the default options). Set the serializer options if consumers expect camelCase.
5. Don't use a Postgres generated column for `type`: the `pgoutput` plugin "does not capture values for generated columns". It isn't needed: the outbox stores the full type.

### Verify with one message

```bash
kcat -C -b <broker> -t outbox.event.<channel> -c 1 -f 'key=%k\nheaders=%h\nvalue=%s\n'
```

Expected (headers wrapped here; kcat prints them on one line):

```text
headers: ...,ce_id=<uuid>,ce_source=wallet,ce_type=com.my-comp.wallet.deposit,ce_subject=<stream id>,
         ce_time=2026-12-13T16:37:08.630838Z,ce_specversion=1.0,content-type=application/json,
         ce_traceparent=00-<32 hex>-<16 hex>-03,baggage=tenant=t1,ce_evdbeventtype=deposited,ce_evdbchannel=accounting
key: <stream id>
value: {"Amount":437}
```

## SQL Server

The setup is the same, with `io.debezium.connector.sqlserver.SqlServerConnector` (not run):

- Enable CDC on the database and on each outbox table.
- `table.include.list` takes `dbo\\.<outbox_table>`.
- `binary.handling.mode=bytes` applies to `VARBINARY`.
- `captured_at` is `datetimeoffset`: check that `ce_time` is RFC 3339 on the wire; the verified result above is for Postgres `timestamptz`.

## MongoDB (not worked out: prefer route A)

These are pointers, not a tested recipe. EvDb's Mongo outbox stores `id` as a BSON UUID and a JSON payload as a sub-document, and neither maps cleanly to binary-mode headers and value. Recommend route A to Mongo users, and use the notes below only if CDC is mandatory.

- The `EventRouter` "is not compatible with the MongoDB connector". Use `io.debezium.connector.mongodb.transforms.outbox.MongoEventRouter`, whose properties are named `collection.*` instead of `table.*`:
  - `collection.field.event.id=id` (EvDb uses `id`, not `_id`)
  - `collection.field.event.payload=payload`
  - `collection.fields.additional.placement=…`
- A payload is a BSON document only for JSON media types (`application/json` or `*+json`). Use `collection.expand.json.payload=true` with `value.converter=org.apache.kafka.connect.storage.StringConverter`, instead of `BinaryDataConverter`.
- `id` is stored as BSON binary (UUID). Check what string reaches `ce_id`; it may need route A.
- The Debezium Mongo outbox page has a known inconsistency: some of its examples show the relational `EventRouter` class. Use `MongoEventRouter`.
- Mongo outbox writes must be in a multi-document transaction (MongoDB 4.0 or later). EvDb already writes the stream and the outbox together.
