using Generator.Equals;
using System.Diagnostics;
using System.Text.Json;
#pragma warning disable CS0657 // Not a valid attribute location for this declaration

namespace EvDb.Core;

[Equatable]
[DebuggerDisplay("[{ShardName}, {Channel} [{StreamCursor.Offset}]:{MessageType}] driven from [{EventType}]")]
public partial record struct EvDbMessage(
                                Guid Id,
                                EvDbEventTypeName EventType,
                                EvDbChannelName Channel,
                                EvDbShardName ShardName,
                                EvDbMessageTypeName MessageType,
                                string SerializeType,
                                [property: IgnoreEquality] DateTimeOffset CapturedAt,
                                string CapturedBy,
                                EvDbStreamCursor StreamCursor,
                                [property: DefaultEquality] EvDbMessagePayloadName Payload) :
                                            IEvDbEventConverter//,
                                                               //IEvDbMessageMeta
{
    public static readonly EvDbMessage Empty = new EvDbMessage() { Id = Guid.Empty };

    public EvDbMessage(EvDbEventTypeName EventType,
                       EvDbChannelName Channel,
                       EvDbShardName ShardName,
                       EvDbMessageTypeName MessageType,
                       string SerializeType,
                       [property: IgnoreEquality] DateTimeOffset CapturedAt,
                       string CapturedBy,
                       EvDbStreamCursor StreamCursor,
                       EvDbMessagePayloadName Payload) : this(Guid.NewGuid(),
                                                                EventType,
                                                                Channel,
                                                                ShardName,
                                                                MessageType,
                                                                SerializeType,
                                                                CapturedAt,
                                                                CapturedBy,
                                                                StreamCursor,
                                                                Payload)
    {
    }

    /// <summary>
    /// W3C <c>traceparent</c> of the trace that was current when the record was persisted.
    /// Null when there was no trace, or before the record is persisted.
    /// </summary>
    [DefaultEquality]
    public string? TraceParent { get; init; }

    /// <summary>
    /// W3C <c>baggage</c> header value that was current when the record was persisted.
    /// Null when there was no baggage, or before the record is persisted.
    /// </summary>
    [DefaultEquality]
    public string? Baggage { get; init; }

    /// <summary>
    /// CloudEvents spec version (e.g. <c>1.0</c>) of a CloudEvents stream's message.
    /// Null when the stream is not a CloudEvents stream.
    /// </summary>
    [DefaultEquality]
    public string? SpecVersion { get; init; }

    /// <summary>
    /// The time when it persist into the storage
    /// </summary>
    public DateTimeOffset? StoredAt { get; init; }

    T IEvDbEventConverter.GetData<T>(JsonSerializerOptions? options)
    {
        var json = JsonSerializer.Deserialize<T>(Payload, options) ?? throw new InvalidCastException(typeof(T).Name);
        return json;
    }
}
