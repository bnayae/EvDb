// Ignore Spelling: Sql

namespace EvDb.Core.Tests;

using EvDb.Core.Adapters;
using System.Collections.Immutable;
using System.Text;
using Xunit.Abstractions;

/// <summary>
/// Calls the storage adapters directly, without a stream factory or views, so that nothing
/// stores a snapshot behind the test's back and every read really goes to the events table.
/// Covers reads past one batch (300 events) and payloads past the old column limits.
/// </summary>
public abstract class StorageAdapterLimitsBaseTests : BaseIntegrationTests
{
    private const int EVENTS_BATCH_SIZE = 300;
    private const string STREAM_TYPE = "limits-stream";
    private const string EVENT_TYPE = "limits-event";
    private const string VIEW_NAME = "limits-view";

    private readonly Lazy<StoreAdapters> _adapters;

    protected StorageAdapterLimitsBaseTests(ITestOutputHelper output, StoreType storeType) :
        base(output, storeType)
    {
        _adapters = new Lazy<StoreAdapters>(() => CreateAdapters(StorageContext));
    }

    private IEvDbStorageStreamAdapter _streamAdapter => _adapters.Value.Stream;
    private IEvDbStorageSnapshotAdapter _snapshotAdapter => _adapters.Value.Snapshot;

    /// <summary>
    /// Creates the adapters under test. SQL Server must connect without MultipleActiveResultSets,
    /// which would hide a reader left open while the next command runs on the same connection.
    /// </summary>
    protected abstract StoreAdapters CreateAdapters(EvDbStorageContext context);

    #region GetEvents_LongStreamWithoutSnapshot_ReadsAllEvents

    [Fact]
    public virtual async Task GetEvents_LongStreamWithoutSnapshot_ReadsAllEvents()
    {
        const int COUNT = EVENTS_BATCH_SIZE * 2 + 150; // 750: two full batches and a partial one
        string streamId = Guid.NewGuid().ToString("N");
        var events = Enumerable.Range(0, COUNT)
                               .Select(i => CreateEvent(streamId, i, $$"""{"index":{{i}}}"""))
                               .ToImmutableList();
        await _streamAdapter.StoreStreamAsync(events, ImmutableList<EvDbMessage>.Empty);

        var cursor = new EvDbStreamCursor(STREAM_TYPE, streamId, 0);
        List<EvDbEvent> read = await _streamAdapter.GetEventsAsync(cursor).ToListAsync();

        Assert.Equal(COUNT, read.Count);
        Assert.Equal(Enumerable.Range(0, COUNT).Select(i => (long)i),
                     read.Select(e => e.StreamCursor.Offset));
    }

    #endregion //  GetEvents_LongStreamWithoutSnapshot_ReadsAllEvents

    #region Snapshot_LargerThan8000Bytes_RoundTrips

    [Fact]
    public virtual async Task Snapshot_LargerThan8000Bytes_RoundTrips()
    {
        byte[] state = CreateJsonPayload(1024 * 1024); // 1 MB
        var address = new EvDbViewAddress(STREAM_TYPE, Guid.NewGuid().ToString("N"), VIEW_NAME);
        var snapshot = new EvDbStoredSnapshotData(address, 10, 10, state);

        await _snapshotAdapter.StoreSnapshotAsync(snapshot);
        EvDbStoredSnapshotResult stored = await _snapshotAdapter.GetSnapshotAsync(address);

        Assert.Equal(10, stored.Offset);
        Assert.Equal(state.Length, stored.State.Length);
        Assert.True(state.AsSpan().SequenceEqual(stored.State));
    }

    #endregion //  Snapshot_LargerThan8000Bytes_RoundTrips

    #region Event_PayloadLargerThan4000Bytes_RoundTrips

    [Fact]
    public virtual async Task Event_PayloadLargerThan4000Bytes_RoundTrips()
    {
        string streamId = Guid.NewGuid().ToString("N");
        byte[] payload = CreateJsonPayload(64 * 1024);
        EvDbEvent e = CreateEvent(streamId, 0, Encoding.UTF8.GetString(payload));
        await _streamAdapter.StoreStreamAsync([e], ImmutableList<EvDbMessage>.Empty);

        var cursor = new EvDbStreamCursor(STREAM_TYPE, streamId, 0);
        List<EvDbEvent> read = await _streamAdapter.GetEventsAsync(cursor).ToListAsync();

        EvDbEvent single = Assert.Single(read);
        Assert.True(payload.AsSpan().SequenceEqual((byte[])single.Payload));
    }

    #endregion //  Event_PayloadLargerThan4000Bytes_RoundTrips

    #region Outbox_PayloadLargerThan4000Bytes_RoundTrips

    [Fact]
    public virtual async Task Outbox_PayloadLargerThan4000Bytes_RoundTrips()
    {
        string streamId = Guid.NewGuid().ToString("N");
        byte[] payload = CreateJsonPayload(64 * 1024);
        EvDbEvent e = CreateEvent(streamId, 0, """{"index":0}""");
        var message = new EvDbMessage(EVENT_TYPE,
                                      EvDbChannelName.Default,
                                      EvDbShardName.Default,
                                      "limits-message",
                                      "application/json",
                                      e.CapturedAt,
                                      e.CapturedBy,
                                      e.StreamCursor,
                                      payload);
        await _streamAdapter.StoreStreamAsync([e], [message]);

        List<EvDbMessageRecord> outbox = await RelationalOutboxTestHelper
                                                .GetOutboxAsync(_storeType, StorageContext, EvDbShardName.Default)
                                                .Where(m => m.StreamId == streamId)
                                                .ToListAsync();

        EvDbMessageRecord single = Assert.Single(outbox);
        Assert.True(payload.AsSpan().SequenceEqual((byte[])single.Payload));
    }

    #endregion //  Outbox_PayloadLargerThan4000Bytes_RoundTrips

    #region Helpers

    private static EvDbEvent CreateEvent(string streamId, long offset, string json)
    {
        var cursor = new EvDbStreamCursor(STREAM_TYPE, streamId, offset);
        return new EvDbEvent(EVENT_TYPE,
                             DateTimeOffset.UtcNow,
                             "limits-tests",
                             cursor,
                             Encoding.UTF8.GetBytes(json));
    }

    /// <summary>
    /// A JSON object of about <paramref name="size"/> bytes. Postgres stores payloads and state as JSON.
    /// </summary>
    private static byte[] CreateJsonPayload(int size)
    {
        string json = $$"""{"data":"{{new string('x', size)}}"}""";
        return Encoding.UTF8.GetBytes(json);
    }

    #endregion //  Helpers
}
