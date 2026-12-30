// Ignore Spelling: Sql

namespace EvDb.Core.Tests;

using Cocona;
using EvDb.Core.Adapters;
using EvDb.Scenes;
using EvDb.UnitTests;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Diagnostics;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks.Dataflow;
using Xunit.Abstractions;

public abstract class ChangeStreamBaseTests : BaseIntegrationTests
{
    private readonly IEvDbNoViews _stream;
    protected readonly IConfiguration _configuration;
    private readonly IEvDbNoViewsFactory _factory;
    private readonly IEvDbChangeStream _changeStream;
    private readonly Guid _streamId;

    #region Ctor

    protected ChangeStreamBaseTests(ITestOutputHelper output, StoreType storeType) :
        base(output, storeType, true)
    {
        var builder = CoconaApp.CreateBuilder();
        var services = builder.Services;

        // Configure logging to use xUnit output
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(new XUnitLoggerProvider(_output));
        builder.Logging.SetMinimumLevel(LogLevel.Debug);

        services.AddEvDb()
                .AddNoViewsFactory(c => c.ChooseStoreAdapter(storeType, TestingStreamStore), StorageContext)
                .DefaultSnapshotConfiguration(c => c.ChooseSnapshotAdapter(storeType, TestingStreamStore, AlternativeContext));
        services.AddEvDb()
                .AddChangeStream(storeType, StorageContext);

        var sp = services.BuildServiceProvider();
        _configuration = sp.GetRequiredService<IConfiguration>();
        _factory = sp.GetRequiredService<IEvDbNoViewsFactory>();
        _streamId = Guid.NewGuid();
        _stream = _factory.Create(_streamId);
        _changeStream = sp.GetRequiredService<IEvDbChangeStream>();
    }

    #endregion //  Ctor

    #region ChangeStream_GetMessages_Succeed

    [Fact]
    public virtual async Task ChangeStream_GetMessages_Succeed()
    {
        const int BATCH_SIZE = 300;
        const int FUTURE_COUNT = 30;
        const int CHUNCK_SIZE = 40;
        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(5);

        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;
        var defaultEventsOptions = EvDbContinuousFetchOptions.ContinueWhenEmpty;
        int count = BATCH_SIZE * 2;
        var startAt = DateTimeOffset.UtcNow.AddMinutes(-1);

        // produce messages before start listening to the change stream
        for (int i = 0; i < count; i += CHUNCK_SIZE)
        {
            await ProcuceStudentReceivedGradeAsync(CHUNCK_SIZE, i);
        }
        await Task.Delay(50); // Change stream ignore last ms

        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        IAsyncEnumerable<ActivityBag<EvDbMessage>> messages =
                        _changeStream.GetFromOutboxAsync(shard, startAt, defaultEventsOptions, cancellationToken);

        long lastOffset = 0;
        await foreach (EvDbMessage message in messages)
        {
            long messageOffset = message.StreamCursor.Offset;
            Assert.Equal(lastOffset, messageOffset - 1);
            lastOffset = messageOffset;

            if (message.MessageType == AvgMessage.PAYLOAD_TYPE)
            {
                AvgMessage data = JsonSerializer.Deserialize<AvgMessage>(message.Payload) ?? throw new Exception("Deserialize returned null");
                Assert.Equal(messageOffset, data!.Avg);
            }
            else if (message.MessageType == StudentPassedMessage.PAYLOAD_TYPE)
            {
                StudentPassedMessage data = JsonSerializer.Deserialize<StudentPassedMessage>(message.Payload) ?? throw new Exception("Deserialize returned null");
                Assert.Equal(88, data.StudentId);
            }
            else
            {
                throw new InvalidOperationException($"Unknown message type: {message.MessageType}");
            }

            if (messageOffset == 50)
            {
                var _ = ProcuceStudentReceivedGradeAsync(FUTURE_COUNT, count); // produce more messages after start listening to the change stream
            }
            if (messageOffset == count + FUTURE_COUNT)
                await cts.CancelAsync();
        }

        Assert.Equal(count + FUTURE_COUNT, lastOffset);
    }

    #endregion //  ChangeStream_GetMessages_Succeed

    #region ChangeStream_GetMessages_Filter_Channels

    [Fact]
    public virtual async Task ChangeStream_GetMessages_Filter_Channels()
    {
        const int BATCH_SIZE = 300;
        const int CHUNCK_SIZE = 40;
        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(5);

        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;
        var defaultEventsOptions = EvDbContinuousFetchOptions.ContinueWhenEmpty;
        int count = BATCH_SIZE * 2;
        var startAt = DateTimeOffset.UtcNow.AddMinutes(-1);

        // produce messages before start listening to the change stream
        for (int i = 0; i < count; i += CHUNCK_SIZE)
        {
            await ProcuceStudentReceivedGradeAsync(CHUNCK_SIZE, i);
        }
        await Task.Delay(50); // Change stream ignore last ms

        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        EvDbMessageFilter filter = EvDbMessageFilter.Create(startAt)
                                                    .AddChannel(AvgMessage.Channels.DEFAULT);
        IAsyncEnumerable<ActivityBag<EvDbMessage>> messages =
                        _changeStream.GetFromOutboxAsync(shard, filter, defaultEventsOptions, cancellationToken);

        await foreach (EvDbMessage message in messages)
        {
            if (message.MessageType == AvgMessage.PAYLOAD_TYPE)
            {
                AvgMessage data = JsonSerializer.Deserialize<AvgMessage>(message.Payload) ?? throw new Exception("Deserialize returned null");
                Assert.NotEqual(0, data!.Avg);
            }
            else
            {
                throw new InvalidOperationException($"Unknown message type: {message.MessageType}");
            }

            if (message.StreamCursor.Offset > count - 5)
                await cts.CancelAsync();
        }
    }

    #endregion //  ChangeStream_GetMessages_Filter_Channels

    #region ChangeStream_GetMessages_Filter_MessageTypes

    [Fact]
    public virtual async Task ChangeStream_GetMessages_Filter_MessageTypes()
    {
        const int BATCH_SIZE = 300;
        const int CHUNCK_SIZE = 40;
        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(5);

        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;
        var defaultEventsOptions = EvDbContinuousFetchOptions.ContinueWhenEmpty;
        int count = BATCH_SIZE * 2;
        var startAt = DateTimeOffset.UtcNow.AddMinutes(-1);

        // produce messages before start listening to the change stream
        for (int i = 0; i < count; i += CHUNCK_SIZE)
        {
            await ProcuceStudentReceivedGradeAsync(CHUNCK_SIZE, i);
        }
        await Task.Delay(50); // Change stream ignore last ms

        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        EvDbMessageFilter filter = EvDbMessageFilter.Create(startAt)
                                                    .AddMessageType(AvgMessage.PAYLOAD_TYPE);
        IAsyncEnumerable<ActivityBag<EvDbMessage>> messages =
                        _changeStream.GetFromOutboxAsync(shard, filter, defaultEventsOptions, cancellationToken);

        await foreach (EvDbMessage message in messages)
        {
            if (message.MessageType == AvgMessage.PAYLOAD_TYPE)
            {
                AvgMessage data = JsonSerializer.Deserialize<AvgMessage>(message.Payload) ?? throw new Exception("Deserialize returned null");
                Assert.NotEqual(0, data!.Avg);
            }
            else
            {
                throw new InvalidOperationException($"Unknown message type: {message.MessageType}");
            }

            if (message.StreamCursor.Offset > count - 5)
                await cts.CancelAsync();
        }
    }

    #endregion //  ChangeStream_GetMessages_Filter_MessageTypes

    #region ChangeStream_GetMessageRecords_Succeed

    [Fact]
    public virtual async Task ChangeStream_GetMessageRecords_Succeed()
    {
        const int BATCH_SIZE = 300;
        const int FUTURE_COUNT = 30;
        const int CHUNCK_SIZE = 40;
        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(5);

        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;
        var defaultEventsOptions = EvDbContinuousFetchOptions.ContinueWhenEmpty;
        int count = BATCH_SIZE * 2;
        var startAt = DateTimeOffset.UtcNow.AddMinutes(-1);

        // produce messages before start listening to the change stream
        for (int i = 0; i < count; i += CHUNCK_SIZE)
        {
            await ProcuceStudentReceivedGradeAsync(CHUNCK_SIZE, i);
        }
        await Task.Delay(50); // Change stream ignore last ms

        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        IAsyncEnumerable<ActivityBag<EvDbMessageRecord>> messages =
                        _changeStream.GetRecordsFromOutboxAsync(shard, startAt, defaultEventsOptions, cancellationToken);

        long lastOffset = 0;
        await foreach (EvDbMessageRecord message in messages)
        {
            long messageOffset = message.Offset;
            Assert.Equal(lastOffset, messageOffset - 1);
            lastOffset = messageOffset;

            if (message.MessageType == AvgMessage.PAYLOAD_TYPE)
            {
                AvgMessage data = JsonSerializer.Deserialize<AvgMessage>(message.Payload) ?? throw new Exception("Deserialize returned null");
                Assert.Equal(messageOffset, data!.Avg);
            }
            else if (message.MessageType == StudentPassedMessage.PAYLOAD_TYPE)
            {
                StudentPassedMessage data = JsonSerializer.Deserialize<StudentPassedMessage>(message.Payload) ?? throw new Exception("Deserialize returned null");
                Assert.Equal(88, data.StudentId);
            }
            else
            {
                throw new InvalidOperationException($"Unknown message type: {message.MessageType}");
            }

            if (messageOffset == 50)
            {
                var _ = ProcuceStudentReceivedGradeAsync(FUTURE_COUNT, count); // produce more messages after start listening to the change stream
            }
            if (messageOffset == count + FUTURE_COUNT)
                await cts.CancelAsync();
        }

        Assert.Equal(count + FUTURE_COUNT, lastOffset);
    }

    #endregion //  ChangeStream_GetMessageRecords_Succeed

    #region ChangeStream_SubscribeToMessage_Succeed

    [Fact]
    public virtual async Task ChangeStream_SubscribeToMessage_Succeed()
    {
        const int BATCH_SIZE = 300;
        const int FUTURE_COUNT = 30;
        const int CHUNCK_SIZE = 40;
        const int BOUNDED_CAPACITY = 50; // check the back-pressure

        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(5);

        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;
        var defaultEventsOptions = EvDbContinuousFetchOptions.ContinueWhenEmpty;
        int count = BATCH_SIZE * 2;
        var startAt = DateTimeOffset.UtcNow.AddMinutes(-1);

        // produce messages before start listening to the change stream
        for (int i = 0; i < count; i += CHUNCK_SIZE)
        {
            await ProcuceStudentReceivedGradeAsync(CHUNCK_SIZE, i);
        }
        await Task.Delay(50); // Change stream ignore last ms

        int total = count + FUTURE_COUNT;
        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        long processingCounter = 0;
        var actionblock = new ActionBlock<ActivityBag<EvDbMessage>>(async message =>
        {
            var processed = Interlocked.Increment(ref processingCounter);

            if (processed == 50)
            {
                var _ = ProcuceStudentReceivedGradeAsync(FUTURE_COUNT, count); // produce more messages after start listening to the change stream
            }
            if (processed == total)
                await cts.CancelAsync();
        }, new ExecutionDataflowBlockOptions
        {
            CancellationToken = CancellationToken.None,
            MaxDegreeOfParallelism = 10,
            BoundedCapacity = BOUNDED_CAPACITY
        });
        Task subscription = _changeStream.SubscribeToMessageAsync(actionblock, shard, startAt, defaultEventsOptions, cancellationToken);

        await subscription; // push all into the action block
        await actionblock.Completion; // all completed

        Assert.Equal(total, processingCounter);
    }

    #endregion //  ChangeStream_SubscribeToMessage_Succeed

    #region ChangeStream_SubscribeToMessageRecords_Succeed

    [Fact]
    public virtual async Task ChangeStream_SubscribeToMessageRecords_Succeed()
    {
        const int BATCH_SIZE = 300;
        const int FUTURE_COUNT = 30;
        const int CHUNCK_SIZE = 40;
        const int BOUNDED_CAPACITY = 50; // check the back-pressure

        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(5);

        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;
        var defaultEventsOptions = EvDbContinuousFetchOptions.ContinueWhenEmpty;
        int count = BATCH_SIZE * 2;
        var startAt = DateTimeOffset.UtcNow.AddMinutes(-1);

        // produce messages before start listening to the change stream
        for (int i = 0; i < count; i += CHUNCK_SIZE)
        {
            await ProcuceStudentReceivedGradeAsync(CHUNCK_SIZE, i);
        }
        await Task.Delay(50); // Change stream ignore last ms

        int total = count + FUTURE_COUNT;
        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        long processingCounter = 0;
        var actionblock = new ActionBlock<ActivityBag<EvDbMessageRecord>>(async message =>
        {
            var processed = Interlocked.Increment(ref processingCounter);

            if (processed == 50)
            {
                var _ = ProcuceStudentReceivedGradeAsync(FUTURE_COUNT, count); // produce more messages after start listening to the change stream
            }
            if (processed == total)
                await cts.CancelAsync();
        }, new ExecutionDataflowBlockOptions
        {
            CancellationToken = CancellationToken.None,
            MaxDegreeOfParallelism = 10,
            BoundedCapacity = BOUNDED_CAPACITY
        });
        Task subscription = _changeStream.SubscribeToMessageRecordsAsync(actionblock, shard, startAt, defaultEventsOptions, cancellationToken);

        await subscription; // push all into the action block
        await actionblock.Completion; // all completed

        Assert.Equal(total, processingCounter);
    }

    #endregion //  ChangeStream_SubscribeToMessageRecords_Succeed

    #region ChangeStream_GetMessages_MoreThanABatchInOneSave_Succeed

    /// <summary>
    /// One save writes more messages than a fetch batch (300).
    /// On Postgres they all share one stored_at (the transaction's start time),
    /// so paging by stored_at alone re-reads the first batch forever.
    /// Paging must continue after the last message read (stored_at, offset, channel, message type, id).
    /// </summary>
    [Fact]
    public virtual async Task ChangeStream_GetMessages_MoreThanABatchInOneSave_Succeed()
    {
        const int BATCH_SIZE = 300;
        int count = BATCH_SIZE * 2 + 50;
        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(10);

        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;
        var startAt = DateTimeOffset.UtcNow.AddMinutes(-1);

        await ProcuceStudentReceivedGradeAsync(count); // a single save (one transaction)
        await Task.Delay(50); // Change stream ignore last ms

        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        IAsyncEnumerable<ActivityBag<EvDbMessage>> messages =
                        _changeStream.GetFromOutboxAsync(shard, startAt, EvDbContinuousFetchOptions.ContinueWhenEmpty, cancellationToken);

        var seen = new HashSet<long>();
        await foreach (EvDbMessage message in messages)
        {
            if (message.StreamCursor.StreamId != _streamId.ToString())
                continue;
            Assert.True(seen.Add(message.StreamCursor.Offset), $"Offset {message.StreamCursor.Offset} was delivered twice");
            if (seen.Count == count)
                await cts.CancelAsync();
        }

        Assert.Equal(count, seen.Count);
    }

    #endregion //  ChangeStream_GetMessages_MoreThanABatchInOneSave_Succeed

    #region ChangeStream_GetMessages_BatchEndsInsideTies_Succeed

    /// <summary>
    /// Every row shares one stored_at, and the batch ends (300, 600, 900) fall inside ties
    /// on each part of the paging key, so every branch of the continuation predicate runs:
    /// row 300 ends inside a message-type tie, row 600 inside an id tie (same offset, channel and type,
    /// different streams), row 900 inside a channel tie.
    /// Relational stores only: the rows are written directly with an explicit stored_at.
    /// </summary>
    [Fact]
    public virtual async Task ChangeStream_GetMessages_BatchEndsInsideTies_Succeed()
    {
        if (_storeType is not (StoreType.Postgres or StoreType.SqlServer))
            return;

        // The fetch batch size (EvDbGetMessagesParameters).
        const int BATCH_SIZE = 300;
        var cancellationDucraion = Debugger.IsAttached
                                        ? TimeSpan.FromMinutes(10)
                                        : TimeSpan.FromSeconds(10);
        using var cts = new CancellationTokenSource(cancellationDucraion);
        var cancellationToken = cts.Token;

        DateTimeOffset storedAt = DateTimeOffset.UtcNow.AddMinutes(-1);
        const string STREAM_TYPE = "keyset-paging";
        string streamA = $"a-{Guid.NewGuid():N}";
        string streamB = $"b-{Guid.NewGuid():N}";
        string streamC = $"c-{Guid.NewGuid():N}";
        var rows = new List<RelationalOutboxTestHelper.RawOutboxRow>();
        long offset = 0;
        void Filler(int count)
        {
            for (int i = 0; i < count; i++)
                rows.Add(new(Guid.NewGuid(), STREAM_TYPE, streamA, ++offset, "c", "t", storedAt));
        }
        void Group(params (string Stream, string Channel, string Type)[] members)
        {
            offset++;
            foreach (var (stream, channel, type) in members)
                rows.Add(new(Guid.NewGuid(), STREAM_TYPE, stream, offset, channel, type, storedAt));
        }

        Filler(BATCH_SIZE - 2);                                         // rows 1..298
        Group((streamA, "c", "t1"), (streamA, "c", "t2"), (streamA, "c", "t3")); // rows 299..301: ends inside a message-type tie
        Filler(BATCH_SIZE - 3);                                         // rows 302..598
        Group((streamA, "c", "t"), (streamB, "c", "t"), (streamC, "c", "t"));    // rows 599..601: ends inside an id tie
        Filler(BATCH_SIZE - 3);                                         // rows 602..898
        Group((streamA, "c1", "t"), (streamA, "c2", "t"), (streamA, "c3", "t")); // rows 899..901: ends inside a channel tie
        Filler(5);

        EvDbShardName shard = EvDbNoViewsOutbox.DEFAULT_SHARD_NAME;
        await RelationalOutboxTestHelper.InsertOutboxAsync(_storeType, StorageContext, shard, rows);

        var ours = new HashSet<string> { streamA, streamB, streamC };
        var expected = rows.Select(r => r.Id).ToHashSet();
        var seen = new HashSet<Guid>();
        IAsyncEnumerable<ActivityBag<EvDbMessage>> messages =
                        _changeStream.GetFromOutboxAsync(shard, storedAt.AddMinutes(-1), EvDbContinuousFetchOptions.ContinueWhenEmpty, cancellationToken);
        await foreach (EvDbMessage message in messages)
        {
            if (!ours.Contains(message.StreamCursor.StreamId))
                continue;
            Assert.True(seen.Add(message.Id), $"Message {message.Id} was delivered twice");
            if (seen.Count == expected.Count)
                await cts.CancelAsync();
        }

        Assert.Equal(expected.Count, seen.Count);
        Assert.Subset(expected, seen);
    }

    #endregion //  ChangeStream_GetMessages_BatchEndsInsideTies_Succeed

    #region ProcuceStudentReceivedGradeAsync

    private async Task ProcuceStudentReceivedGradeAsync(int numOfGrades = 3, int seed = 0)
    {
        for (int i = 1; i <= numOfGrades; i++)
        {
            var grade = new StudentReceivedGradeEvent(i, 88, i + seed);
            await _stream.AppendAsync(grade);
        }
        await _stream.StoreAsync();
    }

    #endregion //  ProcuceStudentReceivedGradeAsync
}