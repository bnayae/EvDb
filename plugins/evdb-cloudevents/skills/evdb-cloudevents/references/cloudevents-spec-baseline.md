# CloudEvents spec baseline

This skill was built against this baseline. It is the default until the user agrees to adopt a newer release (see "Version check" below).

| Item | Baseline |
|---|---|
| CloudEvents spec release | **v1.0.2** (`ce@v1.0.2` on https://github.com/cloudevents/spec/releases) |
| `specversion` value to emit | **`1.0`** (the value has only the major and minor version, so patch releases keep `1.0`) |
| Attribute reference (the user's canonical link) | https://github.com/cloudevents/spec/blob/v1.0/spec.md#required-attributes |
| Wording of the v1.0.2 spec | https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md |
| JSON format | https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md |
| Kafka binding | https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md |
| HTTP binding | https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md |
| C# SDK checked | `CloudNative.CloudEvents` 2.9.0, `CloudNative.CloudEvents.SystemTextJson` 2.9.0, `CloudNative.CloudEvents.Kafka` 3.9.0 |
| Debezium checked | 3.7 (stable). Image `quay.io/debezium/connect:3.7`, run end to end against Postgres and Kafka |
| Baseline recorded | 2026-12-13 |

## Version check (run once per session, before giving mapping advice)

1. Fetch https://github.com/cloudevents/spec/releases (or `/tags`). Look only at **core spec** tags, `ce@vX.Y.Z` or `vX.Y.Z`. Ignore `cesql@*` (the SQL spec), `ce@stable`, `translations` and `*-rc*`.
2. Compare the highest core tag with the baseline `v1.0.2`:
   - **Same:** say nothing beyond "CloudEvents baseline v1.0.2 is current".
   - **Newer patch (v1.0.3 and later):** `specversion` stays `1.0`. Tell the user a newer patch exists, fetch its changelog or spec diff, and summarize any wording changes that affect the mapping. Keep the baseline unless they ask to move.
   - **Newer minor or major (v1.1, v2.0):** tell the user plainly: "CloudEvents vX.Y is released; this skill's mapping was built for v1.0.2 (`specversion` `1.0`)." Fetch the new spec, list changed or removed required attributes, renamed attributes, new type-system rules and binding changes, and **offer** to adapt the user's mapping. Do not switch `specversion` without their agreement.
3. **No web access:** say that the check could not run, and continue on the baseline.
4. **Tooling (only when giving route-specific code or config):**
   - Route A: check the `CloudNative.CloudEvents*` versions on nuget.org.
   - Route B: check the Debezium stable version (shown in the nav of `debezium.io/documentation/reference/stable/`).
   If either is newer than the table above, say so, and check any property or API name you use against the current docs.
5. When the user adopts a new version, record it next to their mapping code (for example in a `CloudEventsSpecVersion` constant comment) so the next session knows the baseline moved for that project.

## Attribute reference

When the user asks about an attribute, answer in this shape:

1. The anchor link.
2. Type and constraints. Text in quotes is verbatim from the spec.
3. What it means. These lines are marked as paraphrase.
4. The EvDb mapping (from `SKILL.md`).

If they want the exact spec wording, fetch the anchor and quote it. **Do not reconstruct spec text from memory.**

The spec base for all anchors is `https://github.com/cloudevents/spec/blob/v1.0/spec.md`.

### Required attributes ([#required-attributes](https://github.com/cloudevents/spec/blob/v1.0/spec.md#required-attributes))

| Attribute | Anchor | Type | Constraints (verbatim fragments) | Meaning (paraphrase) | Examples |
|---|---|---|---|---|---|
| `id` | [#id](https://github.com/cloudevents/spec/blob/v1.0/spec.md#id) | String | "MUST be a non-empty string"; "MUST be unique within the scope of the producer" | Identifies the event. `source` + `id` must be unique per distinct event; a consumer may treat two events with the same `source` and `id` as duplicates. | an event counter; a UUID |
| `source` | [#source-1](https://github.com/cloudevents/spec/blob/v1.0/spec.md#source-1) | URI-reference | "MUST be a non-empty URI-reference"; "An absolute URI is RECOMMENDED" | Identifies the context in which the event happened: the producer's scope for `id`. | `https://github.com/cloudevents`, `urn:uuid:…`, `/sensors/tn-1234567/alerts` |
| `specversion` | [#specversion](https://github.com/cloudevents/spec/blob/v1.0/spec.md#specversion) | String | "MUST be a non-empty string"; producers "MUST use a value of `1.0`" | The version of the CloudEvents spec the event uses. **It is not the version of the message payload.** | `1.0` |
| `type` | [#type](https://github.com/cloudevents/spec/blob/v1.0/spec.md#type) | String | "MUST be a non-empty string"; "SHOULD be prefixed with a reverse-DNS name" | The kind of occurrence. Used for routing, observability and policy. The producer defines the format, which may include a version. | `com.github.pull_request.opened`, `com.example.object.deleted.v2` |

### Optional attributes ([#optional-attributes](https://github.com/cloudevents/spec/blob/v1.0/spec.md#optional-attributes))

| Attribute | Anchor | Type | Constraints | Meaning (paraphrase) |
|---|---|---|---|---|
| `datacontenttype` | [#datacontenttype](https://github.com/cloudevents/spec/blob/v1.0/spec.md#datacontenttype) | String (RFC 2046) | "If present, MUST adhere to the format specified in RFC 2046" | Media type of `data`. In the JSON format, if it is absent, treat `data` as `application/json`. |
| `dataschema` | [#dataschema](https://github.com/cloudevents/spec/blob/v1.0/spec.md#dataschema) | URI | "If present, MUST be a non-empty URI" | Identifies the schema that `data` follows. This is where a payload schema version belongs. |
| `subject` | [#subject](https://github.com/cloudevents/spec/blob/v1.0/spec.md#subject) | String | "If present, MUST be a non-empty string" | The subject of the event, within the context of `source`. Lets a consumer filter without parsing `data`. |
| `time` | [#time](https://github.com/cloudevents/spec/blob/v1.0/spec.md#time) | Timestamp | "If present, MUST adhere to the format specified in RFC 3339" | When the occurrence happened. |

### Event data ([#event-data](https://github.com/cloudevents/spec/blob/v1.0/spec.md#event-data))
Paraphrase: `data` is optional and has no type restriction. It is encoded according to `datacontenttype`. In the JSON format, JSON content goes **inline as a JSON value** in `data`, not as a string. Binary content goes as base64 in `data_base64`. `data` and `data_base64` are mutually exclusive.

### Naming and types ([#attribute-naming-convention](https://github.com/cloudevents/spec/blob/v1.0/spec.md#attribute-naming-convention), [#type-system](https://github.com/cloudevents/spec/blob/v1.0/spec.md#type-system))

- "CloudEvents attribute names MUST consist of lower-case letters ('a' to 'z') or digits ('0' to '9')". They SHOULD NOT exceed 20 characters (paraphrase).
- Types: Boolean, Integer (signed 32-bit), String, Binary (base64), URI, URI-reference, Timestamp (RFC 3339).

### Extensions used by this skill (from the v1.0.2 `extensions/` folder)
| Extension | Attributes | Notes |
|---|---|---|
| [Partitioning](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/extensions/partitioning.md) | `partitionkey` (String, "MUST be a non-empty string") | Groups events that must stay in causal order. The Kafka binding can copy it to the record key. |
| [Distributed Tracing](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/extensions/distributed-tracing.md) | `traceparent` (String, required), `tracestate` (String, optional) | Values in W3C Trace Context format. Carry the starting trace, not one trace per hop. |
| [Sequence](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/extensions/sequence.md) | `sequence` (String, "MUST be a non-empty lexicographically-orderable string"), `sequencetype` (optional) | The only defined `sequencetype` is `Integer` (signed **32-bit**). EvDb offsets are 64-bit: **do not** set `sequencetype=Integer`. |
| `recordedtime` | `recordedtime` (Timestamp) | **Outside the baseline.** It exists on the spec's `main` branch but was not confirmed in v1.0.2. Offer it only as a custom extension, and say so. |

### Bindings (v1.0.2)
| Binding | Binary mode | Structured mode |
|---|---|---|
| Kafka | Every attribute except `data` goes in a `ce_<name>` header (UTF-8). The `content-type` header maps to `datacontenttype`. The value is the raw `data` bytes. | `content-type: application/cloudevents+json; charset=UTF-8`, and the whole event goes in the value. |
| HTTP | `ce-<name>` headers (values percent-encoded). `Content-Type` carries `datacontenttype`; there is no `ce-datacontenttype`. The body is `data`. | `Content-Type: application/cloudevents+json; charset=UTF-8`. Batch: `application/cloudevents-batch+json`. |

Kafka key rule (paraphrase): by default the Kafka key is the key the user provides. An opt-in key mapper may copy `partitionkey` into the key, but it must still send `partitionkey` as an attribute.
