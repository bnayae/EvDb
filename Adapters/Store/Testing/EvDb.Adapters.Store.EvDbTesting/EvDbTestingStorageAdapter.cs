// Ignore Spelling: Testing

using EvDb.Core;
using EvDb.Core.Adapters;
using Microsoft.Extensions.DependencyInjection;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace EvDb.Adapters.Store.Testing;

/// <summary>
/// Testing streamStorage adapter that handles event streams, snapshots, and outbox messages.
/// </summary>
internal sealed class EvDbTestingStorageAdapter : IEvDbStorageStreamAdapter, IEvDbStorageSnapshotAdapter
{
    private readonly EvDbStreamTestingStorage _streamStorage;
    private EvDbSnapshotTestingStorage _snapshotStorage;

    #region Ctor

    public EvDbTestingStorageAdapter(
                        EvDbStorageContext storageContext,
                        IEnumerable<IEvDbOutboxTransformer> transformers,
                        EvDbStreamTestingStorage? streamStorage = null,
                        EvDbSnapshotTestingStorage? snapshotStorage = null)
    {
        _streamStorage = streamStorage ?? new EvDbStreamTestingStorage();
        _snapshotStorage = snapshotStorage ?? new EvDbSnapshotTestingStorage();
    }

    #endregion //  Ctor

    #region GetEventsAsync

    async IAsyncEnumerable<EvDbEvent> IEvDbStorageStreamAdapter.GetEventsAsync(
        EvDbStreamCursor streamCursor,
        [EnumeratorCancellation] CancellationToken cancellation)
    {
        if (cancellation.IsCancellationRequested)
            yield break;
        await Task.Yield(); // Simulate async operation
        if (_streamStorage.Store.TryGetValue(streamCursor, out EvDbTestingStreamData? storedStream))
        {
            var events = storedStream.Events
                                     .SkipWhile(e => e.StreamCursor.Offset < streamCursor.Offset);
            foreach (var storedEvent in events)
            {
                yield return storedEvent;
            }
        }
    }

    #endregion //  GetEventsAsync

    #region GetLastEventAsync

    async Task<long> IEvDbStorageStreamAdapter.GetLastOffsetAsync(
        EvDbStreamAddress address,
        CancellationToken cancellation)
    {
        if (cancellation.IsCancellationRequested)
            return 0;
        await Task.Yield(); // Simulate async operation

        if (!_streamStorage.Store.TryGetValue(address, out EvDbTestingStreamData? storedStream))
            return 0;
        var lastStoredEvent = storedStream.Events[^1];
        return lastStoredEvent.StreamCursor.Offset;
    }

    #endregion //  GetLastOffsetAsync

    #region GetMessagesAsync

    IAsyncEnumerable<ActivityBag<EvDbMessageRecord>> IEvDbChangeStream.GetRecordsFromOutboxAsync(
                                EvDbShardName shard,
                                EvDbMessageFilter filter,
                                EvDbContinuousFetchOptions? options,
                                CancellationToken cancellation)
    {
        throw new NotImplementedException();
    }

    #endregion //  GetFromOutboxAsync

    #region IEvDbStorageStreamAdapter.GetMessagesAsync

    async IAsyncEnumerable<EvDbMessageRecord> IEvDbStorageStreamAdapter.GetMessagesAsync(
        EvDbShardName shard,
        EvDbStreamAddress address,
        long fromOffset,
        long toOffset,
        [EnumeratorCancellation] CancellationToken cancellation)
    {
        if (cancellation.IsCancellationRequested)
            yield break;
        await Task.Yield(); // Simulate async operation
        if (_streamStorage.Store.TryGetValue(address, out EvDbTestingStreamData? storedStream))
        {
            var messages = storedStream.Messages
                                       .Where(m => m.ShardName == shard &&
                                                   m.StreamCursor.Offset >= fromOffset &&
                                                   m.StreamCursor.Offset <= toOffset)
                                       .OrderBy(m => m.StreamCursor.Offset)
                                       .ThenBy(m => m.Channel.Value, StringComparer.Ordinal)
                                       .ThenBy(m => m.MessageType.ToString(), StringComparer.Ordinal);
            foreach (EvDbMessage message in messages)
            {
                yield return message;
            }
        }
    }

    #endregion //  IEvDbStorageStreamAdapter.GetMessagesAsync

    #region StoreStreamAsync

    async Task<StreamStoreAffected> IEvDbStorageStreamAdapter.StoreStreamAsync(IImmutableList<EvDbEvent> events,
                                                                              IImmutableList<EvDbMessage> messages,
                                                                              CancellationToken cancellation)
    {
        await Task.Yield(); // Simulate async operation
        if (events.Count == 0)
            return StreamStoreAffected.Empty;

        EvDbTraceContext trace = EvDbTraceContext.FromActivity(Activity.Current);
        // An absent trace value is stored as null, never as an empty string.
        string? traceParent = string.IsNullOrEmpty(trace.TraceParent) ? null : trace.TraceParent;
        string? baggage = string.IsNullOrEmpty(trace.Baggage) ? null : trace.Baggage;
        events = events.Select(e => e with { TraceParent = traceParent, Baggage = baggage })
                       .ToImmutableList();
        messages = messages.Select(e => e with { TraceParent = traceParent, Baggage = baggage })
                       .ToImmutableList();
        EvDbEvent firstEvent = events.FirstOrDefault();
        EvDbStreamCursor cursor = firstEvent.StreamCursor;
        EvDbStreamAddress address = cursor;

        if (!_streamStorage.Store.TryGetValue(address, out EvDbTestingStreamData? storedStream))
            storedStream = EvDbTestingStreamData.Empty;

        if (storedStream.Events.Count != 0)
        {
            var lasStoredtEvent = storedStream.Events[^1];
            if (firstEvent.StreamCursor.Offset - 1 != lasStoredtEvent.StreamCursor.Offset)
            {
                throw new OCCException(lasStoredtEvent.StreamCursor);
            }
        }

        storedStream = storedStream with
        {
            Events = storedStream.Events.AddRange(events),
            Messages = storedStream.Messages.AddRange(messages)
        };

        var store = _streamStorage.Store.Remove(address)
                                        .Add(address, storedStream);
        _streamStorage.SetStore(store, cursor);

        var storeAffected = new StreamStoreAffected(events.Count, ImmutableDictionary<EvDbShardName, int>.Empty);
        return storeAffected;
    }

    #endregion //  StoreStreamAsync

    #region GetSnapshotAsync

    /// <summary>
    /// Retrieves a stored snapshot for the specified view address.
    /// </summary>
    async Task<EvDbStoredSnapshotResult> IEvDbStorageSnapshotAdapter.GetSnapshotAsync(
                                                EvDbViewAddress viewAddress,
                                                long? maxOffset,
                                                CancellationToken cancellation)
    {
        if (maxOffset is long cap)
            ArgumentOutOfRangeException.ThrowIfNegative(cap);
        if (cancellation.IsCancellationRequested)
            return EvDbStoredSnapshotResult.Empty;
        await Task.Yield(); // Simulate async operation

        if (!_snapshotStorage.Store.TryGetValue(viewAddress, out IImmutableList<EvDbStoredSnapshotData>? storedSnapshot))
            return EvDbStoredSnapshotResult.Empty;
        // Snapshots are kept in insertion order, so the last match is the latest one.
        EvDbStoredSnapshotData? last = maxOffset is long max
                                        ? storedSnapshot.LastOrDefault(s => s.Offset <= max)
                                        : storedSnapshot[^1];
        if (last is null)
            return EvDbStoredSnapshotResult.Empty;
        EvDbStoredSnapshotResult result = new(
            last.Offset,
            last.StoredAt,
            last.State);
        return result;
    }

    #endregion //  GetSnapshotAsync

    #region StoreSnapshotAsync

    /// <summary>
    /// Stores a snapshot.
    /// </summary>
    async Task IEvDbStorageSnapshotAdapter.StoreSnapshotAsync(EvDbStoredSnapshotData snapshotData, CancellationToken cancellation)
    {
        if (cancellation.IsCancellationRequested)
            return;
        await Task.Yield(); // Simulate async operation

        EvDbViewAddress address = snapshotData;
        EvDbSnapshotTestingStorage oldStorage = _snapshotStorage;
        if (!_snapshotStorage.Store.TryGetValue(address, out IImmutableList<EvDbStoredSnapshotData>? storedSnapshot))
            storedSnapshot = ImmutableList<EvDbStoredSnapshotData>.Empty;

        _snapshotStorage = oldStorage with
        {
            Store = oldStorage.Store.SetItem(address, storedSnapshot.Add(snapshotData))
        };
    }

    #endregion //  StoreSnapshotAsync
}
