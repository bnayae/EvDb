using EvDb.Core.Adapters;
using System.Collections.Immutable;

namespace EvDb.Core;
public interface IEvDbStorageStreamAdapter : IEvDbChangeStream
{
    /// <summary>
    /// Gets stored events.
    /// </summary>
    /// <param name="streamCursor">The streamCursor.</param>
    /// <param name="cancellation">The cancellation.</param>
    /// <returns></returns>
    IAsyncEnumerable<EvDbEvent> GetEventsAsync(
                                EvDbStreamCursor streamCursor,
                                CancellationToken cancellation = default);

    /// <summary>
    /// Gets the stored outbox messages of one stream within an offset range, from one shard.
    /// </summary>
    /// <param name="shard">The shard (table/collection) of the messages</param>
    /// <param name="address">The stream address</param>
    /// <param name="fromOffset">The first offset (inclusive)</param>
    /// <param name="toOffset">The last offset (inclusive)</param>
    /// <param name="cancellation">The cancellation.</param>
    /// <returns>Messages ordered by offset, then channel, then message type</returns>
    IAsyncEnumerable<EvDbMessageRecord> GetMessagesAsync(
                                EvDbShardName shard,
                                EvDbStreamAddress address,
                                long fromOffset,
                                long toOffset,
                                CancellationToken cancellation = default);

    /// <summary>
    /// Gets last stored event's offset.
    /// Used when getting a stream that has no views.
    /// In this case the last offset fetched from the events rather than views.
    /// </summary>
    /// <param name="address">The stream address</param>
    /// <param name="cancellation">The cancellation.</param>
    /// <returns></returns>
    Task<long> GetLastOffsetAsync(
                                EvDbStreamAddress address,
                                CancellationToken cancellation = default);

    /// <summary>
    /// Saves the pending events to the stream
    /// </summary>
    /// <param name="events">The events to save</param>
    /// <param name="messages">The messages to save.</param>
    /// <param name="cancellation">The cancellation.</param>
    /// <returns>
    /// Count of added events
    /// </returns>
    Task<StreamStoreAffected> StoreStreamAsync(
        IImmutableList<EvDbEvent> events,
        IImmutableList<EvDbMessage> messages,
        CancellationToken cancellation = default);
}
