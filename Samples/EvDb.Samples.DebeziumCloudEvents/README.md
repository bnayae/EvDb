# EvDb CloudEvents through Debezium to Kafka

Appends `deposit` messages to an EvDb stream marked with
`[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]`. EvDb writes them to the
Postgres outbox table, stock Debezium (the outbox `EventRouter`, no custom code) streams them to
Kafka, and each Kafka record is a binary-mode CloudEvent: the CloudEvents attributes are record
headers, the value is the raw payload.

```
EvDb app -> Postgres outbox (debezium_outbox) -> Debezium Connect -> Kafka topic outbox.event.accounting
```

## Ports

The host ports are deliberately uncommon, so they don't clash with a Postgres or Kafka you already run.

| Service          | Host port | Inside the compose network |
|------------------|-----------|----------------------------|
| Postgres         | 55432     | postgres:5432              |
| Kafka (host)     | 59092     | kafka:19092                |
| Debezium Connect | 58083     | connect:8083               |

The app defaults match them. Override with `EVDB_POSTGRES` (connection string) and
`EVDB_CONNECT_URL`.

## Run

From this folder:

1. Start Postgres (`wal_level=logical`), Kafka and Debezium Connect 3.7:

   ```bash
   docker compose up -d
   ```

2. Run the app. It creates the EvDb schema and outbox tables, then waits for the connector:

   ```bash
   dotnet run
   ```

3. In another terminal, register the connector. The connector needs the outbox table, which the
   app creates on its first start, so registration is a separate one-shot service:

   ```bash
   docker compose --profile connector up registrar
   ```

   Once the connector is `RUNNING` the app appends a deposit every 3 seconds.

4. Read the topic (`kcat` installed on the host):

   ```bash
   kcat -b localhost:59092 -C -t outbox.event.accounting -o beginning \
        -f 'headers: %h\nkey: %k\nvalue: %s\n'
   ```

Clean up with `docker compose down -v`.

## Expected output

```
headers: ...,ce_id=6404ddff-...,ce_source=wallet,ce_type=com.my-comp.wallet.deposit,
         ce_subject=<stream id>,ce_time=2026-12-13T16:37:08.630838Z,ce_specversion=1.0,
         content-type=application/json,ce_traceparent=00-<32 hex>-<16 hex>-03,
         baggage=tenant=t1,ce_evdbeventtype=deposited,ce_evdbchannel=accounting
key: <stream id>
value: {"Amount":437}
```

(Shown wrapped; kcat prints the headers on one line.)

- The record key is the stream id (`ce_subject`), so a stream's messages stay ordered in one partition.
- `ce_type` is `com.my-comp.wallet.deposit`, composed by the outbox from the attribute.
- `ce_traceparent` and `baggage` carry the trace context active when the message was stored; the
  sample starts an `Activity` with `tenant=t1` baggage so they are populated. Without one they are null.
- Debezium adds headers of its own: `id` and `__debezium.context.*`. Consumers should ignore them.

## Streams without `[EvDbCloudEvent]`

A stream without the attribute stores a null `spec_version`. The connector mapping
`spec_version:header:ce_specversion` then still emits a `ce_specversion` header, with a **null
value** (not absent, not empty). For those streams use a separate connector config
that omits `spec_version:header:ce_specversion` from
`transforms.outbox.table.fields.additional.placement` (and use another connector name and
`slot.name`).

## The connector

`connector-postgres.json` is the connector registered by the `registrar` service. Notes:

- `key.converter=StringConverter` is required, otherwise the stream-id key is not a plain string.
- `value.converter=BinaryDataConverter` passes the `payload` BYTEA through unchanged.
- `ce_time` is RFC 3339 as Debezium emits `TIMESTAMPTZ`; no converter setting is needed.
