using EvDb.Core.Adapters;
using EvDb.Scenes;
using EvDb.UnitTests;
using FakeItEasy;
using System.Collections.Immutable;

namespace EvDb.Core.Tests;

[Trait("Kind", "UnitTest")]
public sealed class TimeTravelTests
{
    private readonly IEvDbStorageAdapter _storageAdapter = A.Fake<IEvDbStorageAdapter>();

    #region TimeTravel_YieldsOneStepPerEventFromStartingOffset

    [Fact]
    public async Task TimeTravel_YieldsOneStepPerEventFromStartingOffset()
    {
        var steps = await _storageAdapter
                            .GivenFactoryForTimeTravel(eventCount: 10)
                            .WhenTimeTravelAsync(startingOffset: 4);

        Assert.Equal(Range(4, 10), steps.Select(s => s.Event.StreamCursor.Offset));
    }

    #endregion // TimeTravel_YieldsOneStepPerEventFromStartingOffset

    #region TimeTravel_BatchBoundaries

    [Theory]
    [InlineData(99)]
    [InlineData(100)]
    [InlineData(101)]
    [InlineData(250)]
    public async Task TimeTravel_BatchBoundaries(int eventCount)
    {
        var options = new EvDbTimeTravelOptions { BatchSize = 100 };

        var steps = await _storageAdapter
                            .GivenFactoryForTimeTravel(eventCount)
                            .WhenTimeTravelAsync(startingOffset: 1, options);

        Assert.Equal(Range(1, eventCount), steps.Select(s => s.Event.StreamCursor.Offset));
        int batches = (eventCount + 99) / 100;
        int reads = GetEventsCursors().Count;
        Assert.InRange(reads, batches, batches + 1);
    }

    #endregion // TimeTravel_BatchBoundaries

    #region TimeTravel_StartingOffsetOnBatchBoundary_NoGapNoDuplicate

    [Theory]
    [InlineData(100)]
    [InlineData(101)]
    public async Task TimeTravel_StartingOffsetOnBatchBoundary_NoGapNoDuplicate(long startingOffset)
    {
        var options = new EvDbTimeTravelOptions { BatchSize = 100 };

        var steps = await _storageAdapter
                            .GivenFactoryForTimeTravel(eventCount: 250)
                            .WhenTimeTravelAsync(startingOffset, options);

        Assert.Equal(Range(startingOffset, 250), steps.Select(s => s.Event.StreamCursor.Offset));
    }

    #endregion // TimeTravel_StartingOffsetOnBatchBoundary_NoGapNoDuplicate

    #region TimeTravel_SnapshotAtStartingOffset_YieldsFirstStep

    [Fact]
    public async Task TimeTravel_SnapshotAtStartingOffset_YieldsFirstStep()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 8, snapshotOffsets: [5]);

        var observed = new List<(long Offset, Stats All)>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 5))
        {
            observed.Add((step.Event.StreamCursor.Offset, step.Views.ALL));
        }

        Assert.Equal(Range(5, 8), observed.Select(o => o.Offset));
        Assert.Equal(Steps.TimeTravelStats(5), observed[0].All);
    }

    #endregion // TimeTravel_SnapshotAtStartingOffset_YieldsFirstStep

    #region TimeTravel_FoldsFromBaseSnapshot

    [Fact]
    public async Task TimeTravel_FoldsFromBaseSnapshot()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 10, snapshotOffsets: [5]);

        Stats? all = null;
        StudentStats? student = null;
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 8))
        {
            if (step.Event.StreamCursor.Offset != 8)
                continue;
            all = step.Views.ALL;
            student = step.Views.StudentStats.Students.Single();
        }

        Assert.Equal(6, GetEventsCursors()[0].Offset);
        Assert.Equal(Steps.TimeTravelStats(8), all);
        Assert.Equal(Steps.TimeTravelStudentStatsState(8).Students.Single(), student);
    }

    #endregion // TimeTravel_FoldsFromBaseSnapshot

    #region TimeTravel_ReadsSnapshotsCappedAtStartingOffset

    [Fact]
    public async Task TimeTravel_ReadsSnapshotsCappedAtStartingOffset()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 10, snapshotOffsets: [5, 9]);

        Stats? all = null;
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 8))
        {
            all ??= step.Views.ALL;
        }

        A.CallTo(() => _storageAdapter.GetSnapshotAsync(A<EvDbViewAddress>._, 8, A<CancellationToken>._))
         .MustHaveHappenedTwiceExactly();
        A.CallTo(() => _storageAdapter.GetSnapshotAsync(A<EvDbViewAddress>._, A<long?>.That.Not.IsEqualTo(8), A<CancellationToken>._))
         .MustNotHaveHappened();
        Assert.Equal(6, GetEventsCursors()[0].Offset);
        Assert.Equal(Steps.TimeTravelStats(8), all);
    }

    #endregion // TimeTravel_ReadsSnapshotsCappedAtStartingOffset

    #region TimeTravel_SelectedViews_OnlySelectedAreFolded

    [Fact]
    public async Task TimeTravel_SelectedViews_OnlySelectedAreFolded()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 6);
        var options = new EvDbTimeTravelOptions { SelectedViews = [StatsView.ViewName] };

        var observed = new List<(long Offset, Stats All, int Students)>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 3, options))
        {
            observed.Add((step.Event.StreamCursor.Offset, step.Views.ALL, step.Views.StudentStats.Students.Count));
        }

        Assert.Equal(Range(3, 6), observed.Select(o => o.Offset));
        Assert.All(observed, o => Assert.Equal(Steps.TimeTravelStats(o.Offset), o.All));
        Assert.All(observed, o => Assert.Equal(0, o.Students));
        A.CallTo(() => _storageAdapter.GetSnapshotAsync(
                            A<EvDbViewAddress>.That.Matches(a => a.ViewName == StudentStatsView.ViewName),
                            A<long?>._,
                            A<CancellationToken>._))
         .MustNotHaveHappened();
    }

    #endregion // TimeTravel_SelectedViews_OnlySelectedAreFolded

    #region TimeTravel_SelectedViews_FoldStartFromSelectedSnapshot

    [Fact]
    public async Task TimeTravel_SelectedViews_FoldStartFromSelectedSnapshot()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 10, snapshotOffsets: [5]);
        var options = new EvDbTimeTravelOptions { SelectedViews = [StatsView.ViewName] };

        Stats? all = null;
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 8, options))
        {
            all ??= step.Views.ALL;
        }

        // the unselected view stays empty (offset 0) and must not pull the fold start back
        Assert.Equal(6, GetEventsCursors()[0].Offset);
        Assert.Equal(Steps.TimeTravelStats(8), all);
    }

    #endregion // TimeTravel_SelectedViews_FoldStartFromSelectedSnapshot

    #region TimeTravel_NullSelectedViews_FoldsAllViews

    [Fact]
    public async Task TimeTravel_NullSelectedViews_FoldsAllViews()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 4);
        var options = new EvDbTimeTravelOptions { SelectedViews = null! };

        var observed = new List<(long Offset, Stats All, StudentStats Student)>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 2, options))
        {
            observed.Add((step.Event.StreamCursor.Offset, step.Views.ALL, step.Views.StudentStats.Students.Single()));
        }

        Assert.Equal(Range(2, 4), observed.Select(o => o.Offset));
        Assert.All(observed, o =>
        {
            Assert.Equal(Steps.TimeTravelStats(o.Offset), o.All);
            Assert.Equal(Steps.TimeTravelStudentStatsState(o.Offset).Students.Single(), o.Student);
        });
    }

    #endregion // TimeTravel_NullSelectedViews_FoldsAllViews

    #region TimeTravel_NoViews_FoldStartIsStartingOffset

    [Fact]
    public async Task TimeTravel_NoViews_FoldStartIsStartingOffset()
    {
        var (factory, streamId) = _storageAdapter.GivenNoViewsFactoryForTimeTravel(eventCount: 6);

        var steps = new List<long>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 3))
        {
            steps.Add(step.Event.StreamCursor.Offset);
            Assert.NotEmpty(step.Messages);
        }

        Assert.Equal(Range(3, 6), steps);
        Assert.Equal(3, GetEventsCursors()[0].Offset);
    }

    #endregion // TimeTravel_NoViews_FoldStartIsStartingOffset

    #region TimeTravel_UnknownSelectedView_Throws

    [Fact]
    public async Task TimeTravel_UnknownSelectedView_Throws()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 3);
        var options = new EvDbTimeTravelOptions { SelectedViews = [StatsView.ViewName, "no-such-view"] };

        await using var steps = factory.GetTimeTravelAsync(streamId, 1, options).GetAsyncEnumerator();

        var error = await Assert.ThrowsAsync<ArgumentException>(async () => await steps.MoveNextAsync());
        Assert.Contains("no-such-view", error.Message);
        ThenStorageWasNotRead();
    }

    #endregion // TimeTravel_UnknownSelectedView_Throws

    #region TimeTravel_StartingOffsetBelowOne_Throws

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task TimeTravel_StartingOffsetBelowOne_Throws(long startingOffset)
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 3);

        await using var steps = factory.GetTimeTravelAsync(streamId, startingOffset).GetAsyncEnumerator();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await steps.MoveNextAsync());
        ThenStorageWasNotRead();
    }

    #endregion // TimeTravel_StartingOffsetBelowOne_Throws

    #region TimeTravel_BatchSizeBelowOne_Throws

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task TimeTravel_BatchSizeBelowOne_Throws(int batchSize)
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 3);
        var options = new EvDbTimeTravelOptions { BatchSize = batchSize };

        await using var steps = factory.GetTimeTravelAsync(streamId, 1, options).GetAsyncEnumerator();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await steps.MoveNextAsync());
        ThenStorageWasNotRead();
    }

    #endregion // TimeTravel_BatchSizeBelowOne_Throws

    #region TimeTravel_DefaultOptions_Throws

    [Fact]
    public async Task TimeTravel_DefaultOptions_Throws()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 3);

        await using var steps = factory.GetTimeTravelAsync(streamId, 1, default(EvDbTimeTravelOptions)).GetAsyncEnumerator();

        // `default` has BatchSize 0 (and no SelectedViews)
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await steps.MoveNextAsync());
    }

    #endregion // TimeTravel_DefaultOptions_Throws

    #region TimeTravel_OffsetNotFound_Throws

    [Fact]
    public async Task TimeTravel_OffsetNotFound_Throws()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 3);

        var error = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                            () => (factory, streamId).WhenTimeTravelAsync(startingOffset: 10));

        Assert.Contains($"Offset 10 not found in stream {factory.StreamType}/{streamId}", error.Message);
    }

    #endregion // TimeTravel_OffsetNotFound_Throws

    #region TimeTravel_MessagesGroupedByOffsetAcrossShards

    [Fact]
    public async Task TimeTravel_MessagesGroupedByOffsetAcrossShards()
    {
        var input = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 5);
        IImmutableList<EvDbShardName> shards = EvDbSchoolOutbox.ALL_SHARDS;

        var steps = await input.WhenTimeTravelAsync(startingOffset: 2);

        Assert.True(shards.Count > 1, "the school outbox writes to several shards");
        string[] expectedShards = shards.SelectMany(shard => Enumerable.Repeat(shard.ToString(), Steps.TIME_TRAVEL_MESSAGES_PER_OFFSET))
                                        .ToArray();
        Assert.All(steps, step =>
        {
            long offset = step.Event.StreamCursor.Offset;
            Assert.All(step.Messages, m => Assert.Equal(offset, m.StreamCursor.Offset));
            Assert.Equal(expectedShards, step.Messages.Select(m => m.ShardName.ToString()));
            Assert.All(step.Messages, m => Assert.Equal(Steps.TimeTravelMessageType(m.ShardName), m.MessageType.ToString()));
        });
        foreach (EvDbShardName shard in shards)
        {
            A.CallTo(() => _storageAdapter.GetMessagesAsync(shard, A<EvDbStreamAddress>._, 2, 5, A<CancellationToken>._))
             .MustHaveHappenedOnceExactly();
        }
    }

    #endregion // TimeTravel_MessagesGroupedByOffsetAcrossShards

    #region TimeTravel_NoOutbox_DoesNotReadMessages

    [Fact]
    public async Task TimeTravel_NoOutbox_DoesNotReadMessages()
    {
        var (factory, streamId) = _storageAdapter.GivenProblemsFactoryForTimeTravel(eventCount: 4);

        var offsets = new List<long>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 2))
        {
            offsets.Add(step.Event.StreamCursor.Offset);
            Assert.Empty(step.Messages);
        }

        Assert.Equal(Range(2, 4), offsets);
        A.CallTo(() => _storageAdapter.GetMessagesAsync(A<EvDbShardName>._, A<EvDbStreamAddress>._, A<long>._, A<long>._, A<CancellationToken>._))
         .MustNotHaveHappened();
    }

    #endregion // TimeTravel_NoOutbox_DoesNotReadMessages

    #region TimeTravel_ContinueWhenEmpty_PicksUpLaterEvent

    [Fact(Timeout = 10_000)]
    public async Task TimeTravel_ContinueWhenEmpty_PicksUpLaterEvent()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 3);
        IReadOnlyList<EvDbEvent> events = Steps.CreateTimeTravelEvents(factory.StreamType, streamId, 3);
        int reads = 0;
        A.CallTo(() => _storageAdapter.GetEventsAsync(A<EvDbStreamCursor>._, A<CancellationToken>._))
         .ReturnsLazily((EvDbStreamCursor cursor, CancellationToken _) =>
         {
             int stored = reads++ == 0 ? 2 : 3; // the third event is appended after the first read
             return events.Take(stored).Where(e => e.StreamCursor.Offset >= cursor.Offset).ToAsync();
         });

        var offsets = new List<long>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 1, ContinueWhenEmptyOptions()))
        {
            offsets.Add(step.Event.StreamCursor.Offset);
            if (offsets.Count == 3)
                break;
        }

        Assert.Equal(Range(1, 3), offsets);
    }

    #endregion // TimeTravel_ContinueWhenEmpty_PicksUpLaterEvent

    #region TimeTravel_ContinueWhenEmpty_CancelEndsQuietly

    [Fact(Timeout = 10_000)]
    public async Task TimeTravel_ContinueWhenEmpty_CancelEndsQuietly()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 2);
        using var cts = new CancellationTokenSource();

        var offsets = new List<long>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 1, ContinueWhenEmptyOptions(), cts.Token))
        {
            offsets.Add(step.Event.StreamCursor.Offset);
            if (step.Event.StreamCursor.Offset == 2) // the head
                cts.Cancel();
        }

        Assert.Equal(Range(1, 2), offsets);
    }

    #endregion // TimeTravel_ContinueWhenEmpty_CancelEndsQuietly

    #region TimeTravel_NeverStores

    [Fact]
    public async Task TimeTravel_NeverStores()
    {
        await _storageAdapter
                .GivenFactoryForTimeTravel(eventCount: 20, snapshotOffsets: [5])
                .WhenTimeTravelAsync(startingOffset: 2, new EvDbTimeTravelOptions { BatchSize = 7 });

        A.CallTo(() => _storageAdapter.StoreStreamAsync(A<IImmutableList<EvDbEvent>>._, A<IImmutableList<EvDbMessage>>._, A<CancellationToken>._))
         .MustNotHaveHappened();
        A.CallTo(() => _storageAdapter.StoreSnapshotAsync(A<EvDbStoredSnapshotData>._, A<CancellationToken>._))
         .MustNotHaveHappened();
    }

    #endregion // TimeTravel_NeverStores

    #region TimeTravel_ViewsAcrossSteps_ReflectStateAfterEachEvent

    [Fact]
    public async Task TimeTravel_ViewsAcrossSteps_ReflectStateAfterEachEvent()
    {
        var (factory, streamId) = _storageAdapter.GivenFactoryForTimeTravel(eventCount: 6);

        var observed = new List<(long Offset, EvDbSchoolStreamViews Views, Stats All, StudentStats Student)>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, 2, new EvDbTimeTravelOptions { BatchSize = 2 }))
        {
            observed.Add((step.Event.StreamCursor.Offset,
                          step.Views,
                          step.Views.ALL,
                          step.Views.StudentStats.Students.Single()));
        }

        Assert.Equal(Range(2, 6), observed.Select(o => o.Offset));
        Assert.All(observed, o =>
        {
            Assert.Same(observed[0].Views, o.Views);
            Assert.Equal(Steps.TimeTravelStats(o.Offset), o.All);
            Assert.Equal(Steps.TimeTravelStudentStatsState(o.Offset).Students.Single(), o.Student);
        });
    }

    #endregion // TimeTravel_ViewsAcrossSteps_ReflectStateAfterEachEvent

    #region Helpers

    private static IEnumerable<long> Range(long first, long last) =>
        Enumerable.Range((int)first, (int)(last - first + 1)).Select(o => (long)o);

    private static EvDbTimeTravelOptions ContinueWhenEmptyOptions() => new EvDbTimeTravelOptions
    {
        Fetch = EvDbContinuousFetchOptions.ContinueWhenEmpty with
        {
            DelayWhenEmpty = new DelayStrategy { StartDuration = TimeSpan.FromMilliseconds(10) }
        }
    };

    /// <summary>
    /// The cursors of the events reads, in call order.
    /// </summary>
    private IReadOnlyList<EvDbStreamCursor> GetEventsCursors() =>
        Fake.GetCalls(_storageAdapter)
            .Where(call => call.Method.Name == nameof(IEvDbStorageStreamAdapter.GetEventsAsync))
            .Select(call => (EvDbStreamCursor)call.Arguments[0]!)
            .ToArray();

    private void ThenStorageWasNotRead()
    {
        A.CallTo(() => _storageAdapter.GetEventsAsync(A<EvDbStreamCursor>._, A<CancellationToken>._))
         .MustNotHaveHappened();
        A.CallTo(() => _storageAdapter.GetSnapshotAsync(A<EvDbViewAddress>._, A<long?>._, A<CancellationToken>._))
         .MustNotHaveHappened();
    }

    #endregion // Helpers
}
