namespace EvDb.Core.Tests;

using Cocona;
using EvDb.Core.Adapters;
using EvDb.Scenes;
using EvDb.UnitTests;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

/// <summary>
/// The Testing adapter must read events like the SQL and MongoDB adapters:
/// from the cursor offset, inclusive.
/// </summary>
[Trait("Kind", "Integration")]
[Trait("DB", "TestingStreamStore")]
public class TestingStoreGetEventsTests : BaseIntegrationTests
{
    public TestingStoreGetEventsTests(ITestOutputHelper output) :
        base(output, StoreType.Testing)
    {
    }

    [Fact]
    public async Task GetEventsAsync_FromCursor_IncludesCursorOffset()
    {
        var builder = CoconaApp.CreateBuilder();
        builder.Services.AddEvDb()
                        .AddSchoolStreamFactory(c => c.ChooseStoreAdapter(_storeType, TestingStreamStore), StorageContext)
                        .DefaultSnapshotConfiguration(c => c.ChooseSnapshotAdapter(_storeType, TestingStreamStore));
        var sp = builder.Services.BuildServiceProvider();
        IEvDbSchoolStreamFactory factory = sp.GetRequiredService<IEvDbSchoolStreamFactory>();
        IEvDbSchoolStream stream = factory.Create(Steps.GenerateStreamId());
        await stream.AppendAsync(new CourseCreatedEvent(1, "Math", 30));
        await stream.AppendAsync(new CourseCreatedEvent(2, "Art", 20));
        await stream.AppendAsync(new CourseCreatedEvent(3, "Music", 10));
        await stream.StoreAsync();
        IEvDbStorageStreamAdapter reader = EvDbTestingStorageAdapterFactory.CreateStreamAdapter(StorageContext, TestingStreamStore);

        var events = await reader.GetEventsAsync(new EvDbStreamCursor(stream.StreamAddress, 2)).ToEnumerableAsync();

        Assert.Equal([2L, 3L], events.Select(e => e.StreamCursor.Offset));
    }
}
