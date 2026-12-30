// Ignore Spelling: Occ

using System.Data;

namespace EvDb.Core.Adapters.Internals;

public readonly record struct EvDbGetMessagesParameters
{
    private const int BATCH_SIZE = 300;

    public EvDbGetMessagesParameters(
                                EvDbMessageFilter filter,
                                EvDbContinuousFetchOptions options)
    {
        Channels = filter.Channels?.Any() == true
                        ? filter.Channels.Select(m => m.Value).ToArray()
                        : [];
        MessageTypes = filter.MessageTypes?.Any() == true
                        ? filter.MessageTypes.Select(m => m.Value).ToArray()
                        : [];
        SinceDate = filter.Since;
    }

    public int BatchSize { get; } = BATCH_SIZE; // Default batch size for fetching messages

    public string[] Channels { get; }

    public string[] MessageTypes { get; }

    public DateTimeOffset SinceDate { get; init; }

    /// <summary>
    /// True once a batch was read: the next batch continues after the last message read
    /// (<see cref="SinceDate"/>, <see cref="AfterOffset"/>, <see cref="AfterChannel"/>,
    /// <see cref="AfterMessageType"/>, <see cref="AfterId"/>), the fetch order.
    /// Paging by stored_at alone stalls when more messages than a batch share one stored_at
    /// (Postgres stamps every row of a transaction with the transaction's start time).
    /// </summary>
    public bool HasCursor { get; init; }

    public long AfterOffset { get; init; }

    public string AfterChannel { get; init; } = string.Empty;

    public string AfterMessageType { get; init; } = string.Empty;

    public Guid AfterId { get; init; }

    public EvDbGetMessagesParameters ContinueFrom(EvDbMessage? last)
    {
        if (last == null)
            return this;

        if (!last.Value.StoredAt.HasValue)
            throw new InvalidOperationException("The last message must have a StoredAt value to continue from it.");

        EvDbMessage m = last.Value;
        var parameters = this with
        {
            SinceDate = m.StoredAt!.Value,
            HasCursor = true,
            AfterOffset = m.StreamCursor.Offset,
            AfterChannel = m.Channel.Value,
            AfterMessageType = m.MessageType.Value,
            AfterId = m.Id
        };
        return parameters;
    }
}
