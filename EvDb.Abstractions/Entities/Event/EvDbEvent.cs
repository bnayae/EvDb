using Generator.Equals;
using System.Diagnostics;
using System.Text.Json;

namespace EvDb.Core;

[Equatable]
[DebuggerDisplay("{EventType}: {StreamCursor}")]
public partial record struct EvDbEvent(EvDbEventTypeName EventType,
                                [property: IgnoreEquality] DateTimeOffset CapturedAt,
                                string CapturedBy,
                                EvDbStreamCursor StreamCursor,
                                [property: DefaultEquality] EvDbEventPayloadName Payload) :
                                            IEvDbEventConverter,
                                            IEvDbEventMeta
{
    public static readonly EvDbEvent Empty = new EvDbEvent();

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
    /// The time when it persist into the storage
    /// </summary>
    public DateTimeOffset? StoredAt { get; init; }

    /// <summary>
    /// Application headers stamped when the event was appended; empty when none.
    /// </summary>
    [DefaultEquality]
    public EvDbEventHeaders Headers { get; init; }

    T IEvDbEventConverter.GetData<T>(JsonSerializerOptions? options)
    {
        var json = JsonSerializer.Deserialize<T>(Payload, options) ?? throw new InvalidCastException(typeof(T).Name);
        return json;
    }
}
