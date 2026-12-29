namespace EvDb.Core.Tests;

using Cocona;
using EvDb.Core.Adapters;
using EvDb.Scenes;
using EvDb.UnitTests;
using Microsoft.Extensions.DependencyInjection;
using System.Transactions;
using Xunit.Abstractions;

/// <summary>
/// Calls the stream adapter directly and checks
/// <see cref="IEvDbStorageStreamAdapter.GetMessagesAsync"/>: the messages of one stream and one shard,
/// within an inclusive offset range, ordered by offset, then channel, then message type.
/// The fixture is a School stream (offsets 1-7: an enlisted student and 6 passing grades) whose outbox writes
/// to <see cref="OutboxShards.Messaging"/> (channels 2 and 3) and <see cref="OutboxShards.MessagingVip"/> (channel 3),
/// next to a second School stream.
/// </summary>
public abstract class StreamMessagesBaseTests : BaseIntegrationTests
{
    private const int GRADES = 6;
    private const string NEVER_MIGRATED_SHARD = "never_migrated";

    private readonly IEvDbSchoolStreamFactory _factory;
    private readonly Lazy<IEvDbStorageStreamAdapter> _adapter;

    protected StreamMessagesBaseTests(ITestOutputHelper output, StoreType storeType) :
        base(output, storeType)
    {
        var builder = CoconaApp.CreateBuilder();
        builder.Services.AddEvDb()
                        .AddSchoolStreamFactory(c => c.ChooseStoreAdapter(storeType, TestingStreamStore), StorageContext)
                        .DefaultSnapshotConfiguration(c => c.ChooseSnapshotAdapter(storeType, TestingStreamStore));
        var sp = builder.Services.BuildServiceProvider();
        _factory = sp.GetRequiredService<IEvDbSchoolStreamFactory>();
        _adapter = new Lazy<IEvDbStorageStreamAdapter>(() => CreateStreamAdapter(StorageContext));
    }

    private IEvDbStorageStreamAdapter Adapter => _adapter.Value;

    /// <summary>
    /// Creates the stream adapter under test.
    /// </summary>
    protected abstract IEvDbStorageStreamAdapter CreateStreamAdapter(EvDbStorageContext context);

    #region Helpers

    private async Task<EvDbStreamAddress> StoreStreamAsync(int grades)
    {
        IEvDbSchoolStream stream = _factory.Create(Steps.GenerateStreamId());
        var student = new StudentEntity(10, "Mikey");
        await stream.AppendAsync(new StudentEnlistedEvent(student));
        for (int i = 1; i <= grades; i++)
        {
            await stream.AppendAsync(new StudentReceivedGradeEvent(i, student.Id, 90));
        }
        await stream.StoreAsync();
        return stream.StreamAddress;
    }

    private async Task<EvDbMessageRecord[]> GetMessagesAsync(EvDbShardName shard,
                                                             EvDbStreamAddress address,
                                                             long from,
                                                             long to)
    {
        ICollection<EvDbMessageRecord> messages = await Adapter.GetMessagesAsync(shard, address, from, to)
                                                               .ToEnumerableAsync();
        return messages.ToArray();
    }

    #endregion //  Helpers

    [Fact]
    public virtual async Task GetMessages_InclusiveRange_ReturnsOnlyThoseOffsets()
    {
        EvDbStreamAddress address = await StoreStreamAsync(GRADES);

        EvDbMessageRecord[] messages = await GetMessagesAsync(OutboxShards.Messaging, address, 3, 5);

        Assert.NotEmpty(messages);
        Assert.All(messages, m => Assert.InRange(m.Offset, 3, 5));
        Assert.Contains(messages, m => m.Offset == 3);
        Assert.Contains(messages, m => m.Offset == 5);
        Assert.Equal(messages.OrderBy(m => m.Offset).Select(m => m.Offset),
                     messages.Select(m => m.Offset));
    }

    [Fact]
    public virtual async Task GetMessages_IgnoresOtherStreams()
    {
        EvDbStreamAddress address = await StoreStreamAsync(GRADES);
        EvDbStreamAddress other = await StoreStreamAsync(3);

        EvDbMessageRecord[] messages = await GetMessagesAsync(OutboxShards.Messaging, address, 1, 100);

        Assert.NotEmpty(messages);
        Assert.All(messages, m => Assert.Equal(address.StreamId, m.StreamId));
        Assert.DoesNotContain(messages, m => m.StreamId == other.StreamId);
    }

    [Fact]
    public virtual async Task GetMessages_OneShardOnly()
    {
        EvDbStreamAddress address = await StoreStreamAsync(GRADES);

        EvDbMessageRecord[] messaging = await GetMessagesAsync(OutboxShards.Messaging, address, 1, 100);
        EvDbMessageRecord[] vip = await GetMessagesAsync(OutboxShards.MessagingVip, address, 1, 100);

        // channel-3 messages go to both shards, channel-2 messages only to Messaging.
        Assert.Equal(GRADES, vip.Length);
        Assert.All(vip, m => Assert.Equal("channel-3", m.Channel));
        Assert.Equal(GRADES * 2, messaging.Length);
        Assert.Contains(messaging, m => m.Channel == "channel-2");
    }

    [Fact]
    public virtual async Task GetMessages_ShardNeverMigrated_ReturnsEmpty()
    {
        EvDbStreamAddress address = await StoreStreamAsync(GRADES);

        EvDbMessageRecord[] messages = await GetMessagesAsync(NEVER_MIGRATED_SHARD, address, 1, 100);

        Assert.Empty(messages);
    }

    [Fact]
    public virtual async Task GetMessages_ShardNeverMigrated_InsideTransaction_DoesNotBreakLaterReads()
    {
        EvDbStreamAddress address = await StoreStreamAsync(GRADES);

        using var scope = new TransactionScope(TransactionScopeOption.Required,
                                               TransactionScopeAsyncFlowOption.Enabled);
        EvDbMessageRecord[] missing = await GetMessagesAsync(NEVER_MIGRATED_SHARD, address, 1, 100);
        EvDbMessageRecord[] vip = await GetMessagesAsync(OutboxShards.MessagingVip, address, 1, 100);
        scope.Complete();

        Assert.Empty(missing);
        Assert.Equal(GRADES, vip.Length);
    }

    [Fact]
    public virtual async Task GetMessages_FromGreaterThanTo_ReturnsEmpty()
    {
        EvDbStreamAddress address = await StoreStreamAsync(GRADES);

        EvDbMessageRecord[] messages = await GetMessagesAsync(OutboxShards.Messaging, address, 5, 3);

        Assert.Empty(messages);
    }

    [Fact]
    public virtual async Task GetMessages_WithinOffset_OrderedByChannelThenMessageType()
    {
        EvDbStreamAddress address = await StoreStreamAsync(GRADES);

        EvDbMessageRecord[] messages = await GetMessagesAsync(OutboxShards.Messaging, address, 1, 100);

        var offsetGroups = messages.GroupBy(m => m.Offset).ToArray();
        Assert.Contains(offsetGroups, g => g.Count() >= 2); // not vacuous
        foreach (var group in offsetGroups)
        {
            var actual = group.Select(m => (m.Channel, m.MessageType)).ToArray();
            var expected = actual.OrderBy(m => m.Channel, StringComparer.Ordinal)
                                 .ThenBy(m => m.MessageType, StringComparer.Ordinal)
                                 .ToArray();
            Assert.Equal(expected, actual);
        }
    }
}
