namespace EvDb.Core.Tests;

using Cocona;
using EvDb.Core.Adapters;
using EvDb.UnitTests;
using FakeItEasy;
using Microsoft.Extensions.DependencyInjection;
using Scenes;
using System.Collections.Immutable;
using System.Reflection;
using System.Text.Json;
using Xunit.Abstractions;

using STATE_TYPE = EvDb.Scenes.StudentStatsState;

internal static class Steps
{
    private const int TEST_ID = 6628;
    private const int STUDENT_ID = 2202;
    private const int NUM_OF_GRADES = 3;

    public static string GenerateStreamId() => $"test-stream-{Guid.NewGuid():N}";
    private static readonly AssemblyName ASSEMBLY_NAME = Assembly.GetExecutingAssembly()?.GetName() ?? throw new NotSupportedException("GetExecutingAssembly");
    private static readonly string DEFAULT_CAPTURE_BY = $"{ASSEMBLY_NAME.Name}-{ASSEMBLY_NAME.Version}";

    #region CreateEvent

    private static EvDbEvent CreateEvent<T>(
        this T data,
        EvDbStreamCursor streamCursor,
        string? capturedBy = null,
        JsonSerializerOptions? options = null)
        where T : IEvDbPayload
    {
        capturedBy = capturedBy ?? DEFAULT_CAPTURE_BY;
        var json = JsonSerializer.SerializeToUtf8Bytes(data, options);
        var result = new EvDbEvent(data.PayloadType, DateTimeOffset.UtcNow, capturedBy, streamCursor, json);
        return result;
    }

    #endregion // CreateEvent

    #region CreateFactory

    private static IEvDbSchoolStreamFactory CreateFactory(
                IEvDbStorageAdapter storageAdapter,
                TimeProvider? timeProvider)
    {
        IServiceProvider sp = CreateServiceProvider(storageAdapter, timeProvider);
        IEvDbSchoolStreamFactory factory = sp.GetRequiredService<IEvDbSchoolStreamFactory>();
        return factory;
    }

    #endregion // CreateFactory

    #region GivenViewFactory

    /// <summary>
    /// Resolves the generated view factory of one view of the school stream,
    /// wired to <paramref name="storageAdapter"/> as its snapshot adapter.
    /// </summary>
    public static (IEvDbViewFactory ViewFactory, EvDbStreamTypeName StreamType) GivenViewFactory(
                IEvDbStorageAdapter storageAdapter,
                string viewPropName)
    {
        IServiceProvider sp = CreateServiceProvider(storageAdapter, null);
        IEvDbSchoolStreamFactory factory = sp.GetRequiredService<IEvDbSchoolStreamFactory>();
        var viewFactory = sp.GetRequiredKeyedService<IEvDbViewFactory>($"{factory.StreamType}:{viewPropName}");
        return (viewFactory, factory.StreamType);
    }

    #endregion // GivenViewFactory

    #region CreateServiceProvider

    private static IServiceProvider CreateServiceProvider(
                IEvDbStorageAdapter storageAdapter,
                TimeProvider? timeProvider)
    {
        var builder = CoconaApp.CreateBuilder();
        var services = builder.Services;
        services.AddSingleton(storageAdapter);
        var evdb = services.AddEvDb()
              .AddSchoolStreamFactory(c => ((IEvDbRegistrationContext)c).UseStorage(storageAdapter));
        services.AddSingleton<TimeProvider>(timeProvider ?? TimeProvider.System);
        return services.BuildServiceProvider();
    }

    #endregion // CreateServiceProvider

    #region GivenLocalAggerate

    public static IEvDbSchoolStream GivenLocalStream(
        this IEvDbStorageAdapter storageAdapter,
        string? streamId = null,
        TimeProvider? timeProvider = null)
    {
        streamId = streamId ?? GenerateStreamId();
        IEvDbSchoolStreamFactory factory = CreateFactory(storageAdapter, timeProvider);
        var stream = factory.Create(streamId);
        return stream;
    }

    #endregion // GivenLocalStream

    #region GivenFactoryForStoredStreamWithEvents

    public static (IEvDbSchoolStreamFactory Factory, string StreamId) GivenFactoryForStoredStreamWithEvents(
        ITestOutputHelper output,
        IEvDbStorageAdapter storageAdapter,
        string? streamId = null,
        Action<IEvDbStorageAdapter, string>? mockGetAsyncResult = null,
        bool withEvents = true,
        TimeProvider? timeProvider = null)
    {
        streamId = streamId ?? GenerateStreamId();
        IEvDbSchoolStreamFactory factory = CreateFactory(storageAdapter, timeProvider);

        if (mockGetAsyncResult == null)
        {
            factory.SetupMockGetAsync(storageAdapter, streamId, withEvents: withEvents);
        }
        else
        {
            mockGetAsyncResult.Invoke(storageAdapter, streamId);
        }
        return (factory, streamId);
    }

    #endregion // GivenFactoryForStoredStreamWithEvents

    #region WhenGetAggregateAsync

    public static async Task<IEvDbSchoolStream> WhenGetStreamAsync(this (IEvDbSchoolStreamFactory Factory, string StreamId) input)
    {
        var (factory, streamId) = input;
        var result = await factory.GetAsync(streamId);
        return result;
    }

    #endregion // WhenGetStreamAsync

    #region WhenAddingPendingEvents

    public static async Task<IEvDbSchoolStream> GivenAddingPendingEventsAsync(
                    this Task<IEvDbSchoolStream> streamTask,
                    int numOfGrades = NUM_OF_GRADES)
    {
        var stream = await streamTask;
        return await stream.WhenAddingPendingEvents(numOfGrades);
    }

    public static async Task<IEvDbSchoolStream> WhenAddingPendingEvents(
                    this IEvDbSchoolStream stream,
                    int numOfGrades = NUM_OF_GRADES)
    {
        if (stream.StoredOffset == 0)
            await stream.EnlistStudent();
        await stream.WhenAddGrades(numOfGrades: numOfGrades);
        return stream;

    }

    #endregion // WhenAddingPendingEvents

    #region SetupMockGetAsync

    public static IEvDbSchoolStreamFactory SetupMockGetAsync(
        this IEvDbSchoolStreamFactory factory,
        IEvDbStorageAdapter storageAdapter,
        string streamId,
        JsonSerializerOptions? serializerOptions = null,
        bool withEvents = true)
    {

        A.CallTo(() => storageAdapter.GetEventsAsync(A<EvDbStreamCursor>.Ignored, A<CancellationToken>.Ignored))
        .ReturnsLazily((EvDbStreamCursor cursor, CancellationToken ct) =>
        {
            if (withEvents)
            {
                List<EvDbEvent> storedEvents = CreateStoredEvents(
                                factory,
                                streamId,
                                serializerOptions,
                                cursor.Offset);
                return storedEvents.ToAsync();
            }
            return Array.Empty<EvDbEvent>().ToAsync();
        });

        return factory;
    }

    #endregion // SetupMockGetAsync

    #region GivenStreamWithStaleEvents

    public static async Task<IEvDbSchoolStream> GivenStreamWithStaleEvents(
        this IEvDbStorageAdapter storageAdapter,
        ITestOutputHelper output)
    {

        A.CallTo(() => storageAdapter.StoreStreamAsync(A<IImmutableList<EvDbEvent>>.Ignored, A<IImmutableList<EvDbMessage>>.Ignored, A<CancellationToken>.Ignored))
                .Throws<OCCException>();
        var stream = await storageAdapter.GivenLocalStreamWithPendingEvents(output, 6);
        return stream;
    }

    #endregion // GivenStreamWithStaleEvents

    #region CreateStoredEvents

    private static List<EvDbEvent> CreateStoredEvents(
        IEvDbSchoolStreamFactory factory,
        string streamId,
        JsonSerializerOptions? serializerOptions,
        long initOffset = 0)
    {
        List<EvDbEvent> storedEvents = new();
        StudentEnlistedEvent student = Steps.CreateStudentEnlistedEvent();
        bool withEnlisted = initOffset == 1;
        if (withEnlisted)
        {
            EvDbStreamCursor cursor = new(factory.StreamType, streamId, initOffset);
            var e = student.CreateEvent(cursor, options: serializerOptions);
            storedEvents.Add(e);
            initOffset++;
        }
        for (int i = 0; i < 3; i++)
        {
            EvDbStreamCursor cursor = new(factory.StreamType, streamId, initOffset + i);
            double gradeValue = DefaultGradeStrategy(i + 1);
            var grade = new StudentReceivedGradeEvent(20992, student.Student.Id, gradeValue);
            var gradeEvent = grade.CreateEvent(cursor, options: serializerOptions);
            storedEvents.Add(gradeEvent);
        }
        return storedEvents;
    }

    #endregion // CreateStoredEvents

    #region GivenNoSnapshot

    public static (IEvDbSchoolStreamFactory Factory, string StreamId) GivenNoSnapshot(
        this (IEvDbSchoolStreamFactory Factory, string StreamId) input,
        IEvDbStorageAdapter storageAdapter)
    {
        A.CallTo(() => storageAdapter.GetSnapshotAsync(
                    A<EvDbViewAddress>.Ignored, A<long?>.Ignored, A<CancellationToken>.Ignored))
            .ReturnsLazily(() => Task.FromResult(EvDbStoredSnapshotResult.Empty));

        return input;
    }

    #endregion // GivenNoSnapshot

    #region GivenHavingSnapshotsWithSameOffset

    public static (IEvDbSchoolStreamFactory Factory, string StreamId) GivenHavingSnapshotsWithSameOffset(
        this (IEvDbSchoolStreamFactory Factory, string StreamId) input,
        IEvDbStorageAdapter storageAdapter)
    {
        return GivenHavingSnapshots(input, storageAdapter, _ => 60);
    }

    #endregion // GivenHavingSnapshotsWithSameOffset

    #region GivenHavingSnapshotsWithDifferentOffset

    public static (IEvDbSchoolStreamFactory Factory, string StreamId) GivenHavingSnapshotsWithDifferentOffset(
        this (IEvDbSchoolStreamFactory Factory, string StreamId) input,
        IEvDbStorageAdapter storageAdapter)
    {
        return GivenHavingSnapshots(input, storageAdapter,
            n => n switch
            {
                StatsView.ViewName => 60,
                StudentStatsView.ViewName => 61,
                _ => throw new NotImplementedException()
            });
    }

    #endregion // GivenHavingSnapshotsWithDifferentOffset

    #region GivenHavingSnapshot

    public static (IEvDbSchoolStreamFactory Factory, string StreamId) GivenHavingSnapshots(
        this (IEvDbSchoolStreamFactory Factory, string StreamId) input,
        IEvDbStorageAdapter storageAdapter,
        Func<string, long> getSnapshotOffset)
    {
        A.CallTo(() => storageAdapter.GetSnapshotAsync(
                    A<EvDbViewAddress>.That.Matches(a => a.ViewName == StudentStatsView.ViewName), A<long?>.Ignored, A<CancellationToken>.Ignored))
            .ReturnsLazily<EvDbStoredSnapshotResult>(() =>
                {
                    long offset = getSnapshotOffset(StudentStatsView.ViewName);
                    var snapshot = CreateStudentStatsSnapshot(offset, input.Factory.Options);
                    return snapshot;
                });

        A.CallTo(() => storageAdapter.GetSnapshotAsync(
                    A<EvDbViewAddress>.That.Matches(a => a.ViewName == StatsView.ViewName), A<long?>.Ignored, A<CancellationToken>.Ignored))
            .ReturnsLazily<EvDbStoredSnapshotResult>(() =>
                {
                    long offset = getSnapshotOffset(StatsView.ViewName);
                    var snapshot = CreateStatsSnapshot(offset, input.Factory.Options);
                    return snapshot;
                });

        A.CallTo(() => storageAdapter.GetSnapshotAsync(
                    A<EvDbViewAddress>.That.Matches(a => a.ViewName == MinEventIntervalSecondsView.ViewName), A<long?>.Ignored, A<CancellationToken>.Ignored))
            .ReturnsLazily<EvDbStoredSnapshotResult>(() =>
                {
                    long offset = getSnapshotOffset(MinEventIntervalSecondsView.ViewName);
                    var snapshot = CreateStatsSnapshot(offset, input.Factory.Options);
                    return snapshot;
                });

        return input;
    }

    #endregion // GivenHavingSnapshot

    #region CreateStudentStatsSnapshot

    public static EvDbStoredSnapshotResult CreateStudentStatsSnapshot(long offset, JsonSerializerOptions? options)
    {
        var student = CreateStudentEntity();
        var stat = new StudentStats(student.Id, student.Name, 70, 20);

        STATE_TYPE state = new STATE_TYPE() { Students = [stat] };
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(state, options);
        EvDbStoredSnapshotResult snp =
            new EvDbStoredSnapshotResult(offset, null, json);
        return snp;
    }

    #endregion // CreateStudentStatsSnapshot

    #region CreateStatsSnapshot

    public static EvDbStoredSnapshotResult CreateStatsSnapshot(long offset, JsonSerializerOptions? options)
    {
        var state = new Stats(200, 100);

        byte[] json = JsonSerializer.SerializeToUtf8Bytes(state, options);
        EvDbStoredSnapshotResult snp =
            new EvDbStoredSnapshotResult(offset, null, json);
        return snp;
    }

    #endregion // CreateStatsSnapshot

    #region CreateStudentEntity

    public static StudentEntity CreateStudentEntity(
        int studentId = 2202,
        string studentName = "Lora")
    {
        var student = new StudentEntity(studentId, studentName);
        return student;
    }

    #endregion // CreateStudentEntity

    #region CreateStudentEnlistedEvent

    public static StudentEnlistedEvent CreateStudentEnlistedEvent(
        int studentId = 2202,
        string studentName = "Lora")
    {
        var student = CreateStudentEntity(studentId, studentName);
        var studentEnlisted = new StudentEnlistedEvent(student);
        return studentEnlisted;
    }

    #endregion // CreateStudentEnlistedEvent

    #region EnlistStudent

    public static async Task<IEvDbSchoolStream> EnlistStudent(this IEvDbSchoolStream stream,
        int studentId = 2202,
        string studentName = "Lora")
    {
        var studentEnlisted = CreateStudentEnlistedEvent();
        await stream.AppendAsync(studentEnlisted);
        return stream;
    }

    #endregion // EnlistStudent

    #region WhenAddGrades

    public static async Task<IEvDbSchoolStream> GivenAddGradesAsync(this Task<IEvDbSchoolStream> streamAsync,
        int testId = TEST_ID,
        int studentId = STUDENT_ID,
        int numOfGrades = NUM_OF_GRADES,
        Func<int, double>? gradeStrategy = null)
    {
        var stream = await streamAsync;
        var result = await stream.GivenAddGrades(testId, studentId, numOfGrades, gradeStrategy);
        return result;
    }

    public static async Task<IEvDbSchoolStream> GivenAddGrades(this IEvDbSchoolStream stream,
        int testId = TEST_ID,
        int studentId = STUDENT_ID,
        int numOfGrades = NUM_OF_GRADES,
        Func<int, double>? gradeStrategy = null) =>
           await stream.WhenAddGrades(testId, studentId, numOfGrades, gradeStrategy);

    public static async Task<IEvDbSchoolStream> WhenAddGrades(this IEvDbSchoolStream stream,
        int testId = TEST_ID,
        int studentId = STUDENT_ID,
        int numOfGrades = NUM_OF_GRADES,
        Func<int, double>? gradeStrategy = null)
    {
        gradeStrategy = gradeStrategy ?? DefaultGradeStrategy;
        for (int i = 1; i <= numOfGrades; i++)
        {
            var grade = new StudentReceivedGradeEvent(testId, studentId, gradeStrategy(i));
            await stream.AppendAsync(grade);
        }

        return stream;
    }

    #endregion // WhenAddGrades

    public static double DefaultGradeStrategy(int i) => i * 30;

    #region GivenStreamRetrievedFromStore

    public static async Task<IEvDbSchoolStream> GivenStreamRetrievedFromStore(
        this IEvDbStorageAdapter storageAdapter,
        ITestOutputHelper output,
        bool withEvents = true)
    {
        var stream = await Steps
                        .GivenFactoryForStoredStreamWithEvents(output, storageAdapter, withEvents: withEvents)
                        .GivenHavingSnapshotsWithSameOffset(storageAdapter)
                        .WhenGetStreamAsync();
        return stream;

    }

    #endregion // GivenStreamRetrievedFromStore

    #region GivenStreamRetrievedFromStoreWithDifferentSnapshotOffset

    public static async Task<IEvDbSchoolStream> GivenStreamRetrievedFromStoreWithDifferentSnapshotOffset(
        this IEvDbStorageAdapter storageAdapter,
        ITestOutputHelper output)
    {
        var stream = await Steps
                        .GivenFactoryForStoredStreamWithEvents(output, storageAdapter, withEvents: true)
                        .GivenHavingSnapshotsWithDifferentOffset(storageAdapter)
                        .WhenGetStreamAsync();
        return stream;

    }

    #endregion // GivenStreamRetrievedFromStoreWithDifferentSnapshotOffset

    #region GivenLocalStreamWithPendingEvents

    public static async Task<IEvDbSchoolStream> GivenLocalStreamWithPendingEvents(
        this IEvDbStorageAdapter storageAdapter,
        ITestOutputHelper output,
        int numOfGrades = NUM_OF_GRADES,
        TimeProvider? timeProvider = null)
    {
        return await GivenLocalStream(storageAdapter, timeProvider: timeProvider)
                            .WhenAddingPendingEvents(numOfGrades);
    }

    #endregion // GivenLocalStreamWithPendingEvents

    #region WhenStreamIsSaved

    public static Task<IEvDbSchoolStream> GivenStreamIsSavedAsync(
        this IEvDbSchoolStream stream) => stream.WhenStreamIsSavedAsync();

    public static async Task<IEvDbSchoolStream> GivenStreamIsSavedAsync(
        this Task<IEvDbSchoolStream> streamTask)
    {
        var stream = await streamTask;
        return await stream.WhenStreamIsSavedAsync();
    }

    public async static Task<IEvDbSchoolStream> WhenStreamIsSavedAsync(
        this IEvDbSchoolStream stream)
    {
        await stream.StoreAsync();
        return stream;
    }

    public async static Task<IEvDbSchoolStream> WhenStreamIsSavedAsync(
        this Task<IEvDbSchoolStream> streamAsync)
    {
        var stream = await streamAsync;
        await stream.StoreAsync();
        return stream;
    }

    #endregion // WhenStreamIsSavedAsync

    #region GivenStoredEvents

    public static async Task<IEvDbSchoolStream> GivenStoredEvents(
        this IEvDbStorageAdapter storageAdapter,
        ITestOutputHelper output)
    {
        IEvDbSchoolStream stream = await storageAdapter.GivenLocalStreamWithPendingEvents(output)
                     .WhenStreamIsSavedAsync();
        return stream;
    }

    #endregion // GivenStoredEvents

    #region GivenFactoryForTimeTravel

    /// <summary>
    /// A school stream factory over a faked storage that holds a stored stream of
    /// <paramref name="eventCount"/> events (offset 1 enlists a student, every later offset grades it),
    /// snapshots of every view at <paramref name="snapshotOffsets"/>,
    /// and <see cref="TIME_TRAVEL_MESSAGES_PER_OFFSET"/> messages per offset in every outbox shard.
    /// </summary>
    public static (IEvDbSchoolStreamFactory Factory, string StreamId) GivenFactoryForTimeTravel(
        this IEvDbStorageAdapter storageAdapter,
        int eventCount,
        IEnumerable<long>? snapshotOffsets = null)
    {
        string streamId = GenerateStreamId();
        IEvDbSchoolStreamFactory factory = CreateFactory(storageAdapter, null);
        IReadOnlyList<EvDbEvent> events = CreateTimeTravelEvents(factory.StreamType, streamId, eventCount);

        storageAdapter.GivenStoredEventsForTimeTravel(events);
        storageAdapter.GivenSnapshotsForTimeTravel(snapshotOffsets ?? [], factory.Options);
        storageAdapter.GivenStoredMessagesForTimeTravel(EvDbSchoolOutbox.ALL_SHARDS, eventCount);

        return (factory, streamId);
    }

    #endregion // GivenFactoryForTimeTravel

    #region GivenProblemsFactoryForTimeTravel

    /// <summary>
    /// A factory of a stream without an outbox (<see cref="IProblemsFactory"/>),
    /// over a faked storage that holds a stored stream of <paramref name="eventCount"/> events.
    /// </summary>
    public static (IProblemsFactory Factory, string StreamId) GivenProblemsFactoryForTimeTravel(
        this IEvDbStorageAdapter storageAdapter,
        int eventCount)
    {
        var services = CoconaApp.CreateBuilder().Services;
        services.AddEvDb()
              .AddIssueStreamFactory(c => ((IEvDbRegistrationContext)c).UseStorage(storageAdapter));
        services.AddSingleton(TimeProvider.System);
        IProblemsFactory factory = services.BuildServiceProvider().GetRequiredService<IProblemsFactory>();

        string streamId = GenerateStreamId();
        storageAdapter.GivenStoredEventsForTimeTravel(CreateTimeTravelEvents(factory.StreamType, streamId, eventCount));
        storageAdapter.GivenSnapshotsForTimeTravel([], null);

        return (factory, streamId);
    }

    #endregion // GivenProblemsFactoryForTimeTravel

    #region GivenNoViewsFactoryForTimeTravel

    /// <summary>
    /// A factory of a stream without views (<see cref="IEvDbNoViewsFactory"/>),
    /// over a faked storage that holds a stored stream of <paramref name="eventCount"/> events
    /// and their messages in every shard of its outbox.
    /// </summary>
    public static (IEvDbNoViewsFactory Factory, string StreamId) GivenNoViewsFactoryForTimeTravel(
        this IEvDbStorageAdapter storageAdapter,
        int eventCount)
    {
        var services = CoconaApp.CreateBuilder().Services;
        services.AddEvDb()
              .AddNoViewsFactory(c => ((IEvDbRegistrationContext)c).UseStorage(storageAdapter));
        services.AddSingleton(TimeProvider.System);
        IEvDbNoViewsFactory factory = services.BuildServiceProvider().GetRequiredService<IEvDbNoViewsFactory>();

        string streamId = GenerateStreamId();
        storageAdapter.GivenStoredEventsForTimeTravel(CreateTimeTravelEvents(factory.StreamType, streamId, eventCount));
        storageAdapter.GivenStoredMessagesForTimeTravel(EvDbNoViewsOutbox.ALL_SHARDS, eventCount);

        return (factory, streamId);
    }

    #endregion // GivenNoViewsFactoryForTimeTravel

    #region UseStorage

    /// <summary>
    /// Registers <paramref name="storageAdapter"/> as the stream's and the snapshots' storage.
    /// </summary>
    private static void UseStorage(this IEvDbRegistrationContext context, IEvDbStorageAdapter storageAdapter)
    {
        context.Services.AddKeyedScoped<IEvDbStorageStreamAdapter>(context.Address.ToString(), (_, _) => storageAdapter);
        context.Services.AddKeyedScoped<IEvDbStorageSnapshotAdapter>(context.Address.ToString(), (_, _) => storageAdapter);
    }

    #endregion // UseStorage

    #region GivenStoredEventsForTimeTravel

    /// <summary>
    /// Fakes <see cref="IEvDbStorageStreamAdapter.GetEventsAsync"/>:
    /// the events from the cursor's offset (inclusive) onward.
    /// </summary>
    public static IEvDbStorageAdapter GivenStoredEventsForTimeTravel(
        this IEvDbStorageAdapter storageAdapter,
        IEnumerable<EvDbEvent> events)
    {
        A.CallTo(() => storageAdapter.GetEventsAsync(A<EvDbStreamCursor>.Ignored, A<CancellationToken>.Ignored))
         .ReturnsLazily((EvDbStreamCursor cursor, CancellationToken _) =>
                            events.Where(e => e.StreamCursor.Offset >= cursor.Offset).ToAsync());
        return storageAdapter;
    }

    #endregion // GivenStoredEventsForTimeTravel

    #region GivenSnapshotsForTimeTravel

    /// <summary>
    /// Fakes <see cref="IEvDbStorageSnapshotAdapter.GetSnapshotAsync"/>:
    /// the newest of <paramref name="snapshotOffsets"/> at or before the max offset,
    /// holding the state of a full fold up to it; empty when there is none.
    /// </summary>
    private static void GivenSnapshotsForTimeTravel(
        this IEvDbStorageAdapter storageAdapter,
        IEnumerable<long> snapshotOffsets,
        JsonSerializerOptions? options)
    {
        long[] offsets = snapshotOffsets.ToArray();
        A.CallTo(() => storageAdapter.GetSnapshotAsync(A<EvDbViewAddress>.Ignored, A<long?>.Ignored, A<CancellationToken>.Ignored))
         .ReturnsLazily((EvDbViewAddress address, long? maxOffset, CancellationToken _) =>
         {
             long[] candidates = offsets.Where(o => o <= (maxOffset ?? long.MaxValue)).ToArray();
             if (candidates.Length == 0)
                 return Task.FromResult(EvDbStoredSnapshotResult.Empty);

             long offset = candidates.Max();
             byte[] state = address.ViewName switch
             {
                 StudentStatsView.ViewName => JsonSerializer.SerializeToUtf8Bytes(TimeTravelStudentStatsState(offset), options),
                 StatsView.ViewName => JsonSerializer.SerializeToUtf8Bytes(TimeTravelStats(offset), options),
                 _ => throw new NotSupportedException(address.ViewName)
             };
             return Task.FromResult(new EvDbStoredSnapshotResult(offset, null, state));
         });
    }

    #endregion // GivenSnapshotsForTimeTravel

    #region GivenStoredMessagesForTimeTravel

    /// <summary>
    /// Fakes <see cref="IEvDbStorageStreamAdapter.GetMessagesAsync"/> of every shard:
    /// <see cref="TIME_TRAVEL_MESSAGES_PER_OFFSET"/> messages per stored offset within the range,
    /// each message type naming its shard (<see cref="TimeTravelMessageType"/>).
    /// </summary>
    private static void GivenStoredMessagesForTimeTravel(
        this IEvDbStorageAdapter storageAdapter,
        IEnumerable<EvDbShardName> shards,
        int eventCount)
    {
        foreach (EvDbShardName shard in shards)
        {
            A.CallTo(() => storageAdapter.GetMessagesAsync(shard, A<EvDbStreamAddress>.Ignored, A<long>.Ignored, A<long>.Ignored, A<CancellationToken>.Ignored))
             .ReturnsLazily((EvDbShardName _, EvDbStreamAddress address, long fromOffset, long toOffset, CancellationToken _) =>
             {
                 long last = Math.Min(toOffset, eventCount);
                 IEnumerable<EvDbMessageRecord> records =
                     from offset in Enumerable.Range((int)fromOffset, (int)Math.Max(0, last - fromOffset + 1))
                     from channel in Enumerable.Range(1, TIME_TRAVEL_MESSAGES_PER_OFFSET)
                     select new EvDbMessageRecord
                     {
                         Id = Guid.NewGuid(),
                         StreamType = address.StreamType,
                         StreamId = address.StreamId,
                         Offset = offset,
                         EventType = "student-received-grade",
                         Channel = $"channel-{channel}",
                         MessageType = TimeTravelMessageType(shard),
                         SerializeType = "json",
                         Payload = Array.Empty<byte>(),
                         CapturedBy = DEFAULT_CAPTURE_BY,
                         CapturedAt = DateTimeOffset.UtcNow
                     };
                 return records.ToAsync();
             });
        }
    }

    #endregion // GivenStoredMessagesForTimeTravel

    #region CreateTimeTravelEvents

    /// <summary>
    /// A stored stream: offset 1 enlists a student, every later offset grades it
    /// (<see cref="TimeTravelGrade"/>).
    /// </summary>
    public static IReadOnlyList<EvDbEvent> CreateTimeTravelEvents(
        EvDbStreamTypeName streamType,
        string streamId,
        int eventCount)
    {
        StudentEnlistedEvent student = CreateStudentEnlistedEvent();
        var events = new List<EvDbEvent>(eventCount);
        for (long offset = 1; offset <= eventCount; offset++)
        {
            EvDbStreamCursor cursor = new(streamType, streamId, offset);
            EvDbEvent e = offset == 1
                ? student.CreateEvent(cursor)
                : new StudentReceivedGradeEvent(TEST_ID, student.Student.Id, TimeTravelGrade(offset)).CreateEvent(cursor);
            events.Add(e);
        }
        return events;
    }

    #endregion // CreateTimeTravelEvents

    #region TimeTravel expectations

    public const int TIME_TRAVEL_MESSAGES_PER_OFFSET = 2;

    public static double TimeTravelGrade(long offset) => offset * 10;

    public static string TimeTravelMessageType(EvDbShardName shard) => $"message-of-{shard}";

    /// <summary>
    /// The `stats` view (ALL) after folding the stream up to <paramref name="offset"/>.
    /// </summary>
    public static Stats TimeTravelStats(long offset)
    {
        var grades = Enumerable.Range(2, (int)Math.Max(0, offset - 1)).Select(o => TimeTravelGrade(o)).ToArray();
        return new Stats(grades.Sum(), grades.Length);
    }

    /// <summary>
    /// The `student-stats` view after folding the stream up to <paramref name="offset"/>.
    /// </summary>
    public static StudentStatsState TimeTravelStudentStatsState(long offset)
    {
        StudentEntity student = CreateStudentEntity();
        Stats stats = TimeTravelStats(offset);
        var studentStats = new StudentStats(student.Id, student.Name, stats.Sum, stats.Count);
        return new StudentStatsState { Students = ImmutableList.Create(studentStats) };
    }

    #endregion // TimeTravel expectations

    #region WhenTimeTravelAsync

    /// <summary>
    /// Runs a Time Travel to its end and keeps the steps.
    /// The steps share one live views object, so read views during the enumeration, not from the result.
    /// </summary>
    public static async Task<IReadOnlyList<EvDbTimeTravelStep<EvDbSchoolStreamViews>>> WhenTimeTravelAsync(
        this (IEvDbSchoolStreamFactory Factory, string StreamId) input,
        long startingOffset,
        EvDbTimeTravelOptions? options = null)
    {
        var (factory, streamId) = input;
        var steps = new List<EvDbTimeTravelStep<EvDbSchoolStreamViews>>();
        await foreach (var step in factory.GetTimeTravelAsync(streamId, startingOffset, options))
        {
            steps.Add(step);
        }
        return steps;
    }

    #endregion // WhenTimeTravelAsync
}
