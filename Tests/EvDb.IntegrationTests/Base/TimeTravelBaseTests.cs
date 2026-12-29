namespace EvDb.Core.Tests;

using Cocona;
using EvDb.Core.Adapters;
using EvDb.Scenes;
using EvDb.UnitTests;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

/// <summary>
/// Calls <see cref="IEvDbSchoolStreamFactory.GetTimeTravelAsync{TId}"/> end to end over a real store:
/// a School stream of 250 events (an enlisted student and 249 grades), stored in batches of 10 appends
/// so the views' snapshot strategies store snapshots all along the stream
/// and the outbox writes messages into several shards.
/// </summary>
public abstract class TimeTravelBaseTests : BaseIntegrationTests
{
    private const int EVENTS = 250;
    private const int APPENDS_PER_STORE = 10;
    private const int STARTING_OFFSET = 120;

    // The views' storage names (StatsView and StudentStatsView are internal to the scenes assembly).
    private static readonly string[] ViewNames = ["stats", "student-stats"];
    // Uncapped, then every 5th offset: a snapshot written at any probed offset changes the sequence.
    private static readonly long?[] SnapshotCaps = [null, .. Enumerable.Range(0, EVENTS / 5).Select(i => (long?)(1 + i * 5))];

    // Above the default Max Pool Size (100) of Npgsql and SqlClient: a leaked connection per early break exhausts the pool.
    private const int EARLY_BREAKS = 110;

    private readonly IEvDbSchoolStreamFactory _factory;
    private readonly Lazy<IEvDbStorageStreamAdapter> _streamAdapter;
    private readonly IServiceProvider _sp;

    protected TimeTravelBaseTests(ITestOutputHelper output, StoreType storeType) :
        base(output, storeType)
    {
        var builder = CoconaApp.CreateBuilder();
        builder.Services.AddEvDb()
                        .AddSchoolStreamFactory(c => c.ChooseStoreAdapter(storeType, TestingStreamStore), StorageContext)
                        .DefaultSnapshotConfiguration(c => c.ChooseSnapshotAdapter(storeType, TestingStreamStore));
        _sp = builder.Services.BuildServiceProvider();
        _factory = _sp.GetRequiredService<IEvDbSchoolStreamFactory>();
        _streamAdapter = new Lazy<IEvDbStorageStreamAdapter>(() => CreateStreamAdapter(StorageContext));
    }

    private IEvDbStorageStreamAdapter StreamAdapter => _streamAdapter.Value;

    /// <summary>
    /// Creates the stream adapter under test.
    /// </summary>
    protected abstract IEvDbStorageStreamAdapter CreateStreamAdapter(EvDbStorageContext context);

    #region Helpers

    private async Task<EvDbStreamAddress> StoreStreamAsync()
    {
        IEvDbSchoolStream stream = _factory.Create(Steps.GenerateStreamId());
        var student = new StudentEntity(10, "Mikey");
        await stream.AppendAsync(new StudentEnlistedEvent(student));
        for (int i = 1; i < EVENTS; i++)
        {
            await stream.AppendAsync(new StudentReceivedGradeEvent(i, student.Id, 50 + i % 50));
            if (i % APPENDS_PER_STORE == 0)
                await stream.StoreAsync();
        }
        await stream.StoreAsync();
        Assert.Equal(EVENTS, stream.StoredOffset);
        return stream.StreamAddress;
    }

    private async Task<EvDbEvent[]> GetEventsAsync(EvDbStreamAddress address)
    {
        ICollection<EvDbEvent> events = await StreamAdapter.GetEventsAsync(new EvDbStreamCursor(address, 1))
                                                           .ToEnumerableAsync();
        return events.ToArray();
    }

    private async Task<EvDbMessageRecord[]> GetMessagesAsync(EvDbShardName shard, EvDbStreamAddress address)
    {
        ICollection<EvDbMessageRecord> messages = await StreamAdapter.GetMessagesAsync(shard, address, 1, EVENTS)
                                                                     .ToEnumerableAsync();
        return messages.ToArray();
    }

    private async Task<(EvDbShardName Shard, EvDbMessageRecord[] Messages)[]> GetAllMessagesAsync(EvDbStreamAddress address)
    {
        var all = new List<(EvDbShardName, EvDbMessageRecord[])>();
        foreach (EvDbShardName shard in EvDbSchoolOutbox.ALL_SHARDS)
        {
            all.Add((shard, await GetMessagesAsync(shard, address)));
        }
        return all.ToArray();
    }

    private async Task<long[]> GetSnapshotOffsetsAsync(EvDbStreamAddress address)
    {
        var offsets = new List<long>();
        foreach (string view in ViewNames)
        {
            var viewAddress = new EvDbViewAddress(address.StreamType, address.StreamId, view);
            // The factory's own snapshot adapter (keyed by the stream type, the default snapshot configuration):
            // the Testing store keeps snapshots per adapter instance.
            var snapshotAdapter = _sp.GetRequiredKeyedService<IEvDbStorageSnapshotAdapter>(address.StreamType.ToString());
            foreach (long? cap in SnapshotCaps)
            {
                EvDbStoredSnapshotResult snapshot = await snapshotAdapter.GetSnapshotAsync(viewAddress, cap);
                offsets.Add(snapshot.Offset);
            }
        }
        return offsets.ToArray();
    }

    #endregion //  Helpers

    [Fact]
    public virtual async Task TimeTravel_FromMiddle_MatchesStoredHistory()
    {
        EvDbStreamAddress address = await StoreStreamAsync();
        var storedMessages = await GetAllMessagesAsync(address);
        Assert.All(storedMessages, s => Assert.NotEmpty(s.Messages)); // not vacuous
        // The base snapshot is below the starting offset, so the Base Snapshot path is exercised.
        long[] snapshotOffsets = await GetSnapshotOffsetsAsync(address);
        Assert.Contains(snapshotOffsets, o => o > 0 && o <= STARTING_OFFSET);

        var steps = new List<(long Offset, (EvDbShardName, string, string, Guid)[] Messages)>();
        Stats? lastAll = null;
        StudentStats[] lastStudents = [];
        await foreach (var step in _factory.GetTimeTravelAsync(address.StreamId, STARTING_OFFSET))
        {
            steps.Add((step.Event.StreamCursor.Offset,
                       step.Messages.Select(m => (m.ShardName, m.Channel.ToString(), m.MessageType.ToString(), m.Id))
                                    .ToArray()));
            lastAll = step.Views.ALL;
            lastStudents = step.Views.StudentStats.Students.ToArray();
        }

        Assert.Equal(EVENTS - STARTING_OFFSET + 1, steps.Count);
        Assert.Equal(Enumerable.Range(STARTING_OFFSET, steps.Count).Select(i => (long)i),
                     steps.Select(s => s.Offset));
        foreach (var (offset, actual) in steps)
        {
            var expected = storedMessages.SelectMany(s => s.Messages.Where(m => m.Offset == offset)
                                                                    .Select(m => (s.Shard, m.Channel, m.MessageType, m.Id)))
                                         .ToArray();
            Assert.Equal(expected, actual);
        }

        IEvDbSchoolStream head = await _factory.GetAsync(address.StreamId) ?? throw new InvalidOperationException("stream not found");
        Assert.Equal(head.Views.ALL, lastAll);
        Assert.Equal(head.Views.StudentStats.Students.ToArray(), lastStudents);
    }

    [Fact]
    public virtual async Task TimeTravel_StopEarly_ThenQueryAgain_Succeeds()
    {
        EvDbStreamAddress address = await StoreStreamAsync();

        // Each early break must release its reader and connection, otherwise the pool runs dry.
        for (int i = 0; i < EARLY_BREAKS; i++)
        {
            int taken = 0;
            await foreach (var step in _factory.GetTimeTravelAsync(address.StreamId, STARTING_OFFSET))
            {
                if (++taken == 3)
                    break;
            }
            Assert.Equal(3, taken);
        }

        IEvDbSchoolStream stream = await _factory.GetAsync(address.StreamId) ?? throw new InvalidOperationException("stream not found");
        Assert.Equal(EVENTS, stream.StoredOffset);
    }

    [Fact]
    public virtual async Task TimeTravel_WritesNothing()
    {
        EvDbStreamAddress address = await StoreStreamAsync();
        EvDbEvent[] eventsBefore = await GetEventsAsync(address);
        var messagesBefore = await GetAllMessagesAsync(address);
        long[] snapshotsBefore = await GetSnapshotOffsetsAsync(address);

        await foreach (var _ in _factory.GetTimeTravelAsync(address.StreamId, STARTING_OFFSET))
        {
        }

        EvDbEvent[] eventsAfter = await GetEventsAsync(address);
        var messagesAfter = await GetAllMessagesAsync(address);
        long[] snapshotsAfter = await GetSnapshotOffsetsAsync(address);
        Assert.Equal(EVENTS, eventsBefore.Length);
        Assert.Equal(eventsBefore.Length, eventsAfter.Length);
        Assert.Equal(messagesBefore.Select(s => (s.Shard, s.Messages.Length)),
                     messagesAfter.Select(s => (s.Shard, s.Messages.Length)));
        Assert.Equal(snapshotsBefore, snapshotsAfter);
    }
}
