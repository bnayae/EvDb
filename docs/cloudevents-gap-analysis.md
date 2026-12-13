# CloudEvents Gap Analysis

**Spec:** [CloudEvents v1.0.2](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md) (CNCF)
**Scope:** `EvDbEvent` (stream events), `EvDbMessage` / `EvDbMessageRecord` (outbox messages), and the Kafka / SNS / SQS sinks.
**Goal:** Become CloudEvents-compatible, and know what that costs (**takes**) and what it breaks (**breaks**).

Legend: ✅ compatible · 🟡 maps with a convention · 🔴 missing or incompatible

---

## 1. Where CloudEvents applies

| EvDb concept | Is it a CloudEvent? | Notes |
|---|---|---|
| `EvDbEvent` (stream event) | Optional | An internal fact of one stream. CE matters only when events are exported (for example replay or analytics). |
| `EvDbMessage` (outbox) | **Yes, the main target** | This is what leaves the system through the sinks. Most gaps below matter here first. |

---

## 2. Naming gaps (same concept, different name or shape)

These are **mapping problems**. The data already exists. Fix them with a mapper at the edge; there is no need to rename the C# API.

| CloudEvents attribute | Req. | EvDb today | Status | Proposed mapping |
|---|---|---|---|---|
| `type` | required | `EventType` (event), `MessageType` (message) | 🟡 | Use as is. CE *recommends* a reverse-DNS prefix (`com.acme.order.created`); EvDb names are short (`student-enlisted`). An optional prefix option could add one. |
| `time` | optional | `CapturedAt` | ✅ | Direct (RFC 3339). |
| `subject` | optional | `StreamCursor.StreamId` | 🟡 | `subject = StreamId`. |
| `source` | required | none (`StreamType` + `CapturedBy` are close) | 🟡 | Convention: `source = /{StreamType}` or a configurable URI-reference base + `StreamType`. **Do not** use `CapturedBy`: it holds an assembly name and version, not an origin. |
| `id` | required | Message: `Id` (Guid) · Event: none | 🟡 / 🔴 | Message: `id = Id`. Event: derive it deterministically from the cursor (`{StreamType}:{StreamId}:{Offset}`). See F2. |
| `datacontenttype` | optional | `SerializeType` (message only, a free-form string) | 🟡 | Map known values to a MIME type (`json` → `application/json`). |
| `data` / `data_base64` | optional | `Payload` (`byte[]`) | 🟡 | The Payload becomes `data` (inline JSON) when the content type is JSON, otherwise `data_base64`. |
| Extension `sequence` | ext. | `StreamCursor.Offset` (`long`) | 🟡 | CE `sequence` is a **string compared lexically**: zero-pad it (`ToString()` already pads to 12 digits). |
| Extension `partitionkey` | ext. | the Kafka key / SNS `MessageGroupId` = `StreamAddress` | 🟡 | `partitionkey = {StreamType}:{StreamId}`. |
| Extension `traceparent` / `tracestate` | ext. | `TelemetryContext`: a **JSON blob** `{traceparent, tracestate, baggage}` | 🟡 | Flatten it into the two CE attributes. `baggage` has no CE attribute: keep it as a custom extension or as a transport header. |
| Extension `recordedtime` | ext. | `StoredAt` | 🟡 | Direct. |
| Custom extensions | ext. | `Headers` (`string → string`) | 🟡 / 🔴 | CE names must be `[a-z0-9]`, should be ≤ 20 characters, and must not collide with reserved names. EvDb accepts **any** key (`X-Tenant`, `tenant_id`). See F6. |
| EvDb-only fields | — | `Channel`, `ShardName`, `EventType` (on a message), `CapturedBy` | 🟡 | Emit them as prefixed extensions (`evdbchannel`, `evdbeventtype`, `evdbcapturedby`). `ShardName` is internal routing: do not emit it. |

**Recommendation:** keep the EvDb property names. CE names are a *wire* concern. Renaming `CapturedAt → Time` and similar would break the public API for no gain.

---

## 3. Feature gaps (capability that does not exist)

| # | Gap | Status | What it takes | What it breaks |
|---|---|---|---|---|
| F1 | **No `specversion`, no CE envelope.** Sinks serialize the raw `EvDbMessageRecord` (PascalCase fields, base64 `Payload`). | 🔴 | A `CloudEventFormatter` (structured mode `application/cloudevents+json`, plus binary mode). A per-sink option such as `EvDbSinkFormat { Legacy, CloudEvents }` (precedent: `SQSMessageFormat`). | **Wire format for every existing consumer.** It must be opt-in; the default stays `Legacy` for at least one major version. |
| F2 | **Events have no stable `id`.** `EvDbEventRecord` gets `Guid.NewGuid()` on each conversion (`// TODO: GuidV7`), and `EvDbEvent` has no `Id`. | 🔴 | A deterministic id (cursor-based, or a UUIDv5 of the cursor). | Nothing if derived. Adding a stored `Id` column means a **schema migration** in every adapter. |
| F3 | **No `source` concept.** | 🔴 | A configurable source base URI (per stream factory or in DI). | Nothing (it is additive). |
| F4 | **No `dataschema` / payload versioning.** `[EvDbDefineEventPayload("name")]` carries only a name. | 🔴 | An optional `Schema` / `Version` on the payload attributes, emitted by the source generator. | Nothing (additive, optional in CE). |
| F5 | **Message headers are dropped.** `EvDbMessageRecord` has no `Headers`; `GetMetadata()` returns `EvDbEventHeaders.Empty`. Event headers never reach the outbox or the wire. | 🔴 | A `Headers` field on the message and its record, and on the outbox table / collection. Copy event headers to messages. | **Outbox schema migration** (SQL Server, Postgres, MongoDB). |
| F6 | **Header keys are not valid CE attribute names.** | 🔴 | Either (a) validate keys against `^[a-z0-9]{1,20}$` on `With()`, or (b) normalize them when mapping (lowercase, strip characters, prefix). | (a) **breaks callers** that use keys like `X-Tenant`. (b) is lossy, and collisions are possible. Prefer (b), with a warning when a key is rewritten. |
| F7 | **No CE protocol bindings.** The Kafka sink sets no `ce_*` headers and `content-type`; SNS/SQS set no CE message attributes. | 🔴 | Binary mode: Kafka `ce_{attr}` headers (Kafka binding spec). SNS/SQS have **no official CE binding**: use structured mode in the body. | Covered by the F1 opt-in. |
| F8 | **No CE consumer side.** `EvDbSQSMessageRecord` and the admin tools parse only the EvDb envelope. | 🔴 | A reader that accepts both formats (detect `specversion`). | Nothing if it reads both formats. |
| F9 | **Trace context is double-encoded.** It is stored as a JSON blob, and also injected as transport headers by the sinks. | 🟡 | The CE mapping flattens it (see section 2). Sinks already inject W3C `traceparent`, which is compatible with the CE Distributed Tracing extension. | Nothing. |
| F10 | **No batch format.** Sinks publish one message at a time. | ✅ (optional) | `application/cloudevents-batch+json` only if needed. | Nothing. |

---

## 4. Already compatible (no work)

- `type` exists and is a non-empty string (the EvDb regex is stricter than CE's).
- `time` is a UTC `DateTimeOffset`, so it serializes to RFC 3339.
- Partitioning by stream already matches CE `partitionkey` semantics.
- W3C trace context is already propagated on Kafka, SNS and SQS.
- `Offset` gives a per-stream total order (CE `sequence`).

---

## 5. Take / break summary

| Area | Takes | Breaks |
|---|---|---|
| Wire format (sinks) | A formatter and a sink option | ⚠️ Existing consumers, **only if it becomes the default** |
| Public C# API | Nothing (mapping only) | Nothing, provided properties are **not renamed** |
| Outbox storage | A `Headers` column (F5) | ⚠️ A migration in every relational and Mongo adapter |
| Event storage | Nothing if the `id` is derived (F2) | ⚠️ A migration only if a stored id is chosen |
| `EvDbEventHeaders` | Key normalization (F6) | ⚠️ Callers, only if strict validation is chosen |
| Source generator | Optional schema / version attributes (F4) | Nothing |

**Minimum path to compliance (no breaking changes):** F1 opt-in formatter + F2 derived id + F3 configurable source + the mappings in section 2. F5 is the only gap that requires a storage migration, and it is needed only if headers must reach consumers.
