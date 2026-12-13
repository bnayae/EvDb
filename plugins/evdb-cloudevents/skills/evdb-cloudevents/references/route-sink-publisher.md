# Route A: custom EvDb sink publisher (Kafka, HTTP, …)

EvDb's sink pipeline (`AddSink().ForMessages()…BuildHostedService()`) reads the outbox and calls every `IEvDbTargetedMessagesSinkPublish` registered under the registration's `Id`. Register your own publisher there. **No change to EvDb is needed.**

Packages (versions checked against the baseline; check for newer ones):

```text
dotnet add package CloudNative.CloudEvents                 # 2.9.0 (core, HTTP extensions, Partitioning)
dotnet add package CloudNative.CloudEvents.SystemTextJson  # 2.9.0 (JsonEventFormatter)
dotnet add package CloudNative.CloudEvents.Kafka           # 3.9.0 (ToKafkaMessage), Kafka only
```

## 1. Conventions: the single place where the user's decisions live

On a stream marked `[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]` the outbox already stores the full type (`com.my-comp.wallet.deposit`) in `message_type`, the spec version in `spec_version` and a media type in `serialize_type`, so the mapper copies them. `TypePrefix` is only a fallback for streams without the attribute.

```csharp
using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.Extensions;
using EvDb.Core;

/// <summary>
/// Maps EvDb outbox messages to CloudEvents.
/// Baseline: CloudEvents v1.0.2 (specversion "1.0"). Update this comment if the project adopts a newer spec.
/// </summary>
public sealed class EvDbCloudEventsConventions
{
    /// <summary>
    /// Fallback type prefix (e.g. "com.my-comp") for streams WITHOUT [EvDbCloudEvent], whose stored message type is the short name.
    /// Streams with the attribute never use it. Prefer the attribute and leave this null.
    /// </summary>
    public string? TypePrefix { get; init; }

    /// <summary>
    /// "" (default) gives source = the stream type ("wallet"), the same value the Debezium route emits.
    /// Use "https://my-comp.com/" for an absolute source when events leave the organization.
    /// </summary>
    public string SourceBase { get; init; } = "";

    /// <summary>Partition key strategy (the user's choice). Default: per-aggregate ordering.</summary>
    public Func<EvDbMessage, string> PartitionKey { get; init; } =
        m => $"{m.StreamCursor.StreamType}:{m.StreamCursor.StreamId}";

    public CloudEvent ToCloudEvent(EvDbMessage m)
    {
        EvDbStreamCursor c = m.StreamCursor;
        string messageType = m.MessageType.ToString();

        // [EvDbCloudEvent] streams store spec_version and the full type; other streams store neither.
        if (m.SpecVersion is { } specVersion && specVersion != CloudEventsSpecVersion.V1_0.VersionId)
            throw new InvalidOperationException($"CloudEvents spec version '{specVersion}' is not supported by this mapper.");
        string type = m.SpecVersion is not null
            ? messageType                                                     // com.my-comp.wallet.deposit, as stored
            : $"{TypePrefix ?? throw new InvalidOperationException("Set TypePrefix or mark the stream with [EvDbCloudEvent].")}.{c.StreamType}.{messageType}";

        // serialize_type is a media type ("application/json" by default), copied as-is.
        string contentType = m.SerializeType.ToString();

        byte[] payload = m.Payload; // implicit conversion
        object data = IsJson(contentType)
            ? JsonDocument.Parse(payload).RootElement.Clone() // inline JSON "data"
            : payload;                                        // binary: data_base64 or the raw value

        var ce = new CloudEvent(CloudEventsSpecVersion.V1_0)
        {
            Id = m.Id.ToString(),
            // Explicit UriKind keeps the source predictable: a base with a scheme is absolute, anything else relative.
            Source = new Uri(SourceBase + c.StreamType, SourceBase.Contains("://") ? UriKind.Absolute : UriKind.Relative),
            Type = type,
            Subject = c.StreamId,
            Time = m.CapturedAt,
            DataContentType = contentType,
            Data = data,
        };
        ce.SetPartitionKey(PartitionKey(m));
        ce["sequence"] = c.Offset.ToString("D19"); // lexicographic order; do not set sequencetype=Integer (64-bit)
        ce[CloudEventExtensionName.EvDbEventType] = m.EventType.ToString();
        ce[CloudEventExtensionName.EvDbChannel] = m.Channel.ToString();

        // The original producer trace, stored as two columns. Both are null when no Activity was current at append time.
        if (!string.IsNullOrEmpty(m.TraceParent))
            ce["traceparent"] = m.TraceParent;
        // Baggage is NOT a CloudEvents attribute: the publishers send it as the plain W3C `baggage` header.
        return ce;
    }

    private static bool IsJson(string contentType)
    {
        string mt = contentType.Split(';')[0].Trim();
        return mt.EndsWith("/json", StringComparison.OrdinalIgnoreCase) || mt.EndsWith("+json", StringComparison.OrdinalIgnoreCase);
    }
}
```

Uses `CloudEventExtensionName` from `SKILL.md`. `tracestate` is not stored by EvDb, so it is never emitted. Header values that the outbox projection copied into the payload (the "messages carry no headers" workaround) are lifted here, per message type.

## 2a. Kafka publisher

```csharp
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.Kafka;
using CloudNative.CloudEvents.SystemTextJson;
using Confluent.Kafka;
using EvDb.Core;
using EvDb.Sinks;
using System.Text;
using System.Text.Json;

public sealed class CloudEventsKafkaPublisher(
    IProducer<string?, byte[]> producer,
    EvDbCloudEventsConventions conventions,
    string topic) : IEvDbTargetedMessagesSinkPublish
{
    private static readonly JsonEventFormatter Formatter = new();

    public string Kind => "Kafka.CloudEvents";

    public async Task PublishMessageToSinkAsync(EvDbMessage message,
                                                JsonSerializerOptions? serializerOptions,
                                                CancellationToken cancellationToken = default)
    {
        CloudEvent ce = conventions.ToCloudEvent(message);
        // Binary mode: ce_* headers + raw data. The Kafka key = partitionkey (done by the SDK).
        Message<string?, byte[]> kafkaMessage = ce.ToKafkaMessage(ContentMode.Binary, Formatter);
        // W3C baggage as a plain `baggage` header, the same as the Debezium route (not ce_baggage).
        if (!string.IsNullOrEmpty(message.Baggage))
            kafkaMessage.Headers.Add("baggage", Encoding.UTF8.GetBytes(message.Baggage));
        await producer.ProduceAsync(topic, kafkaMessage, cancellationToken);
    }
}
```

- Use `ContentMode.Structured` (`application/cloudevents+json`) when consumers need the whole envelope in the value, or when Kafka is older than 0.11.
- The producer must be `IProducer<string?, byte[]>`. EvDb's own Kafka sink uses `<string, string>`, so register a separate producer.

## 2b. HTTP publisher

```csharp
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.Http;
using CloudNative.CloudEvents.SystemTextJson;
using EvDb.Core;
using EvDb.Sinks;
using System.Text.Json;

public sealed class CloudEventsHttpPublisher(
    HttpClient http, EvDbCloudEventsConventions conventions, Uri endpoint) : IEvDbTargetedMessagesSinkPublish
{
    private static readonly JsonEventFormatter Formatter = new();
    public string Kind => "Http.CloudEvents";

    public async Task PublishMessageToSinkAsync(EvDbMessage message,
                                                JsonSerializerOptions? serializerOptions,
                                                CancellationToken cancellationToken = default)
    {
        CloudEvent ce = conventions.ToCloudEvent(message);
        using HttpContent content = ce.ToHttpContent(ContentMode.Binary, Formatter); // ce-* headers
        using var request = new HttpRequestMessage(HttpMethod.Post, endpoint) { Content = content };
        // W3C baggage as the plain `baggage` request header (not ce-baggage).
        if (!string.IsNullOrEmpty(message.Baggage))
            request.Headers.TryAddWithoutValidation("baggage", message.Baggage);
        using HttpResponseMessage response = await http.SendAsync(request, cancellationToken);
        response.EnsureSuccessStatusCode(); // a throw STOPS the EvDb sink processor (no built-in retry): add a resilience policy on the HttpClient
    }
}
```

## 3. Registration

```csharp
using Confluent.Kafka;
using EvDb.Sinks;
using EvDb.Sinks.Internals;
using Microsoft.Extensions.DependencyInjection;

public static class EvDbCloudEventsSinkDI
{
    public static IEvDbSinkRegistration SendCloudEventsToKafka(this IEvDbSinkRegistration registration, string topic)
    {
        registration.Services.AddKeyedSingleton<IEvDbTargetedMessagesSinkPublish>(registration.Id, (sp, _) =>
            new CloudEventsKafkaPublisher(sp.GetRequiredService<IProducer<string?, byte[]>>(),
                                          sp.GetRequiredService<EvDbCloudEventsConventions>(),
                                          topic));
        return registration;
    }
}

// Program.cs
services.AddSingleton(new EvDbCloudEventsConventions()); // the type comes from [EvDbCloudEvent] on the stream factory
services.AddSingleton<IProducer<string?, byte[]>>(_ =>
    new ProducerBuilder<string?, byte[]>(new ProducerConfig { BootstrapServers = "…" }).Build());

services.AddEvDb()
        .AddSink()
        .ForMessages()
            .AddFilter(EvDbMessageFilter.Create(DateTimeOffset.UtcNow).AddChannel("wallet-public"))
            .BuildHostedService()
            .SendCloudEventsToKafka("wallet-events");
```

`AddShard` and `AddFilter` decide which outbox rows become CloudEvents. Keep only one publisher per shard. To filter by message type on an `[EvDbCloudEvent]` stream, use the generated constants, e.g. `.AddMessageType(WalletOutbox.MessageTypes.Deposit)`: the stored type is the full `com.my-comp.wallet.deposit`, so the short name no longer matches.

## Notes

- **Tracing.** `traceparent` and `baggage` carry the **original** producer's trace and baggage, read from the stored columns. EvDb's own sinks start a producer `Activity` and send the stored baggage with it. To keep that, wrap the publish in `ActivitySource.StartActivity(…, ActivityKind.Producer, links: [new ActivityLink(new EvDbTraceContext(message.TraceParent, message.Baggage).ToActivityContext())])`.
- **Baggage on the wire.** `baggage` is not a CloudEvents attribute. Both publishers send it as the plain W3C `baggage` header (Kafka record header, HTTP request header), exactly as the Debezium route does, so W3C propagators read it and the two routes are identical on the wire. In Kafka **structured** mode the header is still added next to the envelope.
- **Old rows.** Rows written by 5.x have `serialize_type = json-default` (not a media type) and no `traceparent`/`baggage`/`spec_version`. Migrate them (see the 6.0.0 changelog) before publishing; `DataContentType = "json-default"` is invalid.
- **Verified (2026-12-13):** sections 1, 2a and 2b and `CloudEventExtensionName` were compiled against EvDb 6.0.0 (net10.0) with the package versions above (0 errors), and section 1 was run on a sample `[EvDbCloudEvent]` message (structured JSON with the full `type`, `traceparent`, `baggage` and inline `data`). Compile and run them again when you change the packages or the EvDb version.
- **SDK behaviour:** in Kafka binary mode, `ToKafkaMessage` puts `partitionkey` **only** in the Kafka key, not in a `ce_partitionkey` header. Consumers that need the attribute read the key, or use structured mode, where it is kept.
- **Failures:** EvDb's sink processor has no retry. An exception thrown by `PublishMessageToSinkAsync` stops the processor. Add resilience (Polly / `Microsoft.Extensions.Http.Resilience`, or the Kafka producer's own retries) inside the publisher.
- **Consumers:** `message.ToCloudEvent(new JsonEventFormatter())` (Kafka) and `request.ToCloudEventAsync(formatter)` (ASP.NET Core, package `CloudNative.CloudEvents.AspNetCore`).
