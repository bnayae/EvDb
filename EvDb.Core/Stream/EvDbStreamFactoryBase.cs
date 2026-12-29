using EvDb.Core.Adapters;
using Microsoft.Extensions.Logging;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using static EvDb.Core.Internals.OtelConstants;

namespace EvDb.Core;

[DebuggerDisplay("{StreamType}")]
public abstract class EvDbStreamFactoryBase<T> : IEvDbStreamFactory<T>
    where T : IEvDbStreamStore, IEvDbEventTypes
{
    protected readonly ILogger _logger;
    protected readonly IEvDbStorageStreamAdapter _storageAdapter;
    private readonly static ActivitySource _trace = Telemetry.Trace;
    private readonly static IEvDbSysMeters _sysMeters = Telemetry.SysMeters;

    #region Ctor

    protected EvDbStreamFactoryBase(
        ILogger logger,
        IEvDbStorageStreamAdapter storageAdapter,
        TimeProvider? timeProvider = null)
        : this(logger, storageAdapter, timeProvider, null)
    {
    }

    protected EvDbStreamFactoryBase(
        ILogger logger,
        IEvDbStorageStreamAdapter storageAdapter,
        TimeProvider? timeProvider,
        IEvDbEventHeadersProvider? headersProvider)
    {
        TimeProvider = timeProvider ?? TimeProvider.System;
        HeadersProvider = headersProvider;
        _logger = logger;
        _storageAdapter = storageAdapter;
    }

    #endregion // Ctor

    public abstract EvDbStreamTypeName StreamType { get; }

    public virtual JsonSerializerOptions? Options { get; }

    #region TimeProvider

    public TimeProvider TimeProvider { get; }

    #endregion // TimeProvider

    /// <summary>
    /// Supplies the headers stamped on appended events; <c>null</c> for none.
    /// </summary>
    public IEvDbEventHeadersProvider? HeadersProvider { get; }

    #region Create

    T IEvDbStreamFactory<T>.Create<TId>(in TId streamId)
    {
        string id = streamId.ToString()!;
        var address = new EvDbStreamAddress(StreamType, id);
        var views = CreateEmptyViews(address);

        OtelTags tags = address.ToOtelTagsToOtelTags();
        using var activity = _trace.StartActivity(tags, "EvDb.Factory.Create");

        var result = OnCreate(id, views, 0);
        return result;
    }

    #endregion // Create

    #region GetAsync

    async Task<T> IEvDbStreamFactory<T>.GetAsync<TId>(TId streamId, CancellationToken cancellationToken)
    {
        string id = streamId.ToString()!;
        var address = new EvDbStreamAddress(StreamType, id);

        OtelTags tags = address.ToOtelTagsToOtelTags();
        using var activity = _trace.StartActivity(tags, "EvDb.Factory.Get");
        using var duration = _sysMeters.MeasureFactoryGetDuration(tags);

        using var snapsActivity = _trace.StartActivity(tags, "EvDb.Factory.GetSnapshots");

        var tasks = ViewFactories.Select(viewFactory => GetViewAsync(viewFactory, address, tags, null, cancellationToken));

        IEvDbViewStore[] views = await Task.WhenAll(tasks);
        T stream;
        if (views.Length == 0)
        {
            long lastOffset = await _storageAdapter.GetLastOffsetAsync(address, cancellationToken);
            stream = OnCreate(id, ImmutableList<IEvDbViewStore>.Empty, lastOffset);
        }
        else
        {
            long lowestOffset = views.Min(m => m.StoreOffset);

            ImmutableList<IEvDbViewStore> immutableViews = views.ToImmutableList();

            var cursor = new EvDbStreamCursor(address, lowestOffset + 1);
            IAsyncEnumerable<EvDbEvent> events =
                _storageAdapter.GetEventsAsync(cursor, cancellationToken);

            long streamOffset = lowestOffset;
            await foreach (EvDbEvent e in events)
            {
                foreach (IEvDbViewStore view in views)
                {
                    view.ApplyEvent(e);
                }
                streamOffset = e.StreamCursor.Offset;
            }
            stream = OnCreate(id, immutableViews, streamOffset);
        }

        return stream;
    }

    #endregion // GetEventsAsync

    #region GetTimeTravelCoreAsync

    /// <summary>
    /// Replays a stream from <paramref name="startingOffset"/>, one step per event:
    /// the event, the views right after it, and the outbox messages it produced.
    /// Nothing is written to the storage.
    /// </summary>
    /// <param name="streamId">The stream identifier.</param>
    /// <param name="startingOffset">The offset of the first step (offsets start at 1).</param>
    /// <param name="options">The Time Travel options.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>
    /// The steps; <see cref="EvDbTimeTravelStep{TViews}.Views"/> is the same live list on every step.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="startingOffset"/> or <see cref="EvDbTimeTravelOptions.BatchSize"/> is less than 1,
    /// or (with <see cref="EvDbContinuousFetchOptions.CompleteWhenEmpty"/>) the stream ends before <paramref name="startingOffset"/>.
    /// </exception>
    /// <exception cref="ArgumentException">A selected view is not a view of the stream.</exception>
    protected async IAsyncEnumerable<EvDbTimeTravelStep<IImmutableList<IEvDbViewStore>>> GetTimeTravelCoreAsync(
        string streamId,
        long startingOffset,
        EvDbTimeTravelOptions options,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            yield break;

        if (startingOffset < 1)
            throw new ArgumentOutOfRangeException(nameof(startingOffset), startingOffset, "Offsets start at 1");
        int batchSize = options.BatchSize;
        if (batchSize < 1)
            throw new ArgumentOutOfRangeException(nameof(options), batchSize, $"{nameof(options.BatchSize)} must be at least 1");
        ImmutableHashSet<string> selectedNames = ImmutableHashSet.CreateRange(StringComparer.Ordinal,
                                                                    options.SelectedViews ?? ImmutableList<string>.Empty);
        string[] unknownViews = selectedNames.Except(ViewFactories.Select(f => f.ViewName)).ToArray();
        if (unknownViews.Length != 0)
        {
            throw new ArgumentException(
                            $"Unknown selected views: [{string.Join(", ", unknownViews)}], the views of {StreamType} are: [{string.Join(", ", ViewFactories.Select(f => f.ViewName))}]",
                            nameof(options));
        }

        var address = new EvDbStreamAddress(StreamType, streamId);
        OtelTags tags = address.ToOtelTagsToOtelTags();
        using var activity = _trace.StartActivity(tags, "EvDb.Factory.TimeTravel");

        #region Views: the selected get their Base Snapshot, the rest stay empty

        bool IsSelected(IEvDbViewFactory viewFactory) => selectedNames.IsEmpty || selectedNames.Contains(viewFactory.ViewName);

        IEvDbViewStore[] viewsArray;
        using (_trace.StartActivity(tags, "EvDb.Factory.GetSnapshots"))
        {
            viewsArray = await Task.WhenAll(ViewFactories.Select(viewFactory =>
                                IsSelected(viewFactory)
                                    ? GetViewAsync(viewFactory, address, tags, startingOffset, cancellationToken)
                                    : Task.FromResult(viewFactory.CreateEmpty(address, Options, TimeProvider))));
        }
        IImmutableList<IEvDbViewStore> views = viewsArray.ToImmutableList();
        IEvDbViewStore[] selectedViews = viewsArray.Where((_, i) => IsSelected(ViewFactories[i])).ToArray();

        #endregion //  Views: the selected get their Base Snapshot, the rest stay empty

        long next = selectedViews.Length == 0
                        ? startingOffset
                        : Math.Min(selectedViews.Min(v => v.StoreOffset) + 1, startingOffset);
        bool reachedStartingOffset = false;
        EvDbContinuousFetchOptions fetch = options.Fetch;
        TimeSpan delay = fetch.DelayWhenEmpty.StartDuration;
        int attemptsWhenEmpty = 0;
        var batch = new List<EvDbEvent>();
        while (!cancellationToken.IsCancellationRequested)
        {
            batch.Clear();
            ILookup<long, EvDbMessage> messages;
            using (_trace.CreateBuilder("EvDb.Factory.TimeTravel.Batch")
                         .WithParent(activity?.Context ?? default)
                         .AddTags(tags)
                         .Start())
            {
                await foreach (EvDbEvent e in _storageAdapter.GetEventsAsync(new EvDbStreamCursor(address, next), cancellationToken))
                {
                    batch.Add(e);
                    if (batch.Count == batchSize)
                        break;
                }
                messages = await GetTimeTravelMessagesAsync(address, tags, batch, startingOffset, cancellationToken);
            }

            foreach (EvDbEvent e in batch)
            {
                if (cancellationToken.IsCancellationRequested)
                    yield break;

                foreach (IEvDbViewStore view in selectedViews)
                {
                    view.ApplyEvent(e);
                }
                long offset = e.StreamCursor.Offset;
                next = offset + 1;
                if (offset < startingOffset)
                    continue;

                reachedStartingOffset = true;
                yield return new EvDbTimeTravelStep<IImmutableList<IEvDbViewStore>>(
                                        e,
                                        views,
                                        messages[offset].ToImmutableList());
            }

            bool reachTheEnd = batch.Count < batchSize;
            (delay, attemptsWhenEmpty, bool shouldExit) = await fetch.DelayWhenEmptyAsync(
                                                                  reachTheEnd,
                                                                  delay,
                                                                  attemptsWhenEmpty,
                                                                  cancellationToken);
            if (!shouldExit)
                continue;
            if (!reachedStartingOffset)
            {
                throw new ArgumentOutOfRangeException(
                                nameof(startingOffset),
                                startingOffset,
                                $"Offset {startingOffset} not found in stream {address.StreamType}/{address.StreamId}");
            }
            break;
        }
    }

    #endregion // GetTimeTravelCoreAsync

    #region GetTimeTravelMessagesAsync

    /// <summary>
    /// Reads the stored outbox messages of the batch's events at or after <paramref name="startingOffset"/>,
    /// grouped by offset; within an offset, in shard order (the <see cref="OutboxShards"/> order), then by channel, then by message type.
    /// </summary>
    /// <param name="address">The stream address.</param>
    /// <param name="tags">The stream's telemetry tags.</param>
    /// <param name="batch">The batch's events, ordered by offset.</param>
    /// <param name="startingOffset">The offset of the first step.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    private async Task<ILookup<long, EvDbMessage>> GetTimeTravelMessagesAsync(
        EvDbStreamAddress address,
        OtelTags tags,
        IReadOnlyList<EvDbEvent> batch,
        long startingOffset,
        CancellationToken cancellationToken)
    {
        var messages = new List<EvDbMessage>();
        IImmutableList<EvDbShardName> shards = OutboxShards;
        long toOffset = batch.Count == 0 ? 0 : batch[^1].StreamCursor.Offset;
        if (shards.Count != 0 && toOffset >= startingOffset)
        {
            long fromOffset = Math.Max(batch[0].StreamCursor.Offset, startingOffset);
            foreach (EvDbShardName shard in shards)
            {
                using var shardActivity = _trace.StartActivity(tags, "EvDb.Factory.TimeTravel.GetMessages")
                                                ?.AddTag(TAG_SHARD_NAME, shard);
                IAsyncEnumerable<EvDbMessageRecord> records =
                    _storageAdapter.GetMessagesAsync(shard, address, fromOffset, toOffset, cancellationToken);
                await foreach (EvDbMessageRecord record in records)
                {
                    EvDbMessage message = record;
                    messages.Add(message with { ShardName = shard });
                }
            }
        }
        return messages.ToLookup(m => m.StreamCursor.Offset);
    }

    #endregion // GetTimeTravelMessagesAsync

    #region GetViewAsync

    /// <summary>
    /// Reads a view from its newest snapshot (at or before <paramref name="maxOffset"/>, when set).
    /// </summary>
    /// <param name="viewFactory">The view factory.</param>
    /// <param name="address">The stream address.</param>
    /// <param name="tags">The stream's telemetry tags.</param>
    /// <param name="maxOffset">The newest offset a snapshot may have; <c>null</c> for no limit.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    private async Task<IEvDbViewStore> GetViewAsync(
        IEvDbViewFactory viewFactory,
        EvDbStreamAddress address,
        OtelTags tags,
        long? maxOffset,
        CancellationToken cancellationToken)
    {
        EvDbViewAddress viewAddress = new(address, viewFactory.ViewName);
        using var snapActivity = _trace.StartActivity(tags, "EvDb.Factory.GetSnapshot")
                                       ?.AddTag(TAG_VIEW_NAME, viewAddress.ViewName);
        IEvDbViewStore view = await viewFactory.GetAsync(viewAddress, Options, TimeProvider, maxOffset, cancellationToken);
        return view;
    }

    #endregion // GetViewAsync

    #region OnCreateAsync

    protected abstract T OnCreate(
        string streamId,
        IImmutableList<IEvDbViewStore> views,
        long lastStoredEventOffset);

    #endregion // OnCreateAsync

    #region CreateEmptyViews

    protected IImmutableList<IEvDbViewStore> CreateEmptyViews(EvDbStreamAddress address)
    {
        var options = Options;
        var views = ViewFactories.Select(viewFactory => viewFactory.CreateEmpty(address, options, TimeProvider));

        var immutable = ImmutableList.CreateRange(views);
        return immutable;
    }

    #endregion // CreateEmptyViews

    #region ViewFactories

    protected abstract IEvDbViewFactory[] ViewFactories { get; }

    #endregion // ViewFactories

    #region OutboxShards

    /// <summary>
    /// The shards (tables/collections) the stream's outbox writes to.
    /// Empty when the stream has no generated outbox.
    /// </summary>
    protected virtual IImmutableList<EvDbShardName> OutboxShards => ImmutableList<EvDbShardName>.Empty;

    #endregion // OutboxShards
}

