namespace EvDb.Core;

public interface IEvDbEventMeta
{
    /// <summary>
    /// The full address of the stream including the offset
    /// </summary>
    EvDbStreamCursor StreamCursor { get; }

    /// <summary>
    /// The type of the event
    /// </summary>
    EvDbEventTypeName EventType { get; }

    /// <summary>
    /// The time of capturing the event (client side time)
    /// </summary>
    DateTimeOffset CapturedAt { get; }

    DateTimeOffset? StoredAt { get; }

    /// <summary>
    /// The user that captured the event
    /// </summary>
    string CapturedBy { get; }

    /// <summary>
    /// W3C <c>traceparent</c> of the trace that was current when the event was persisted.
    /// Null when there was no trace, or before the event is persisted.
    /// </summary>
    string? TraceParent { get; init; }

    /// <summary>
    /// W3C <c>baggage</c> header value that was current when the event was persisted.
    /// Null when there was no baggage, or before the event is persisted.
    /// </summary>
    string? Baggage { get; init; }

    /// <summary>
    /// Application headers stamped when the event was appended
    /// (from the registered <see cref="IEvDbEventHeadersProvider"/>); empty when none.
    /// </summary>
    EvDbEventHeaders Headers { get; }
}
