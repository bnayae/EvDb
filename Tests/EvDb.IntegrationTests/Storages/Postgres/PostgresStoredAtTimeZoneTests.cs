namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.Postgres;
using EvDb.Core.Adapters;
using System.Collections.Immutable;
using System.Text;
using Xunit.Abstractions;

/// <summary>
/// stored_at must be the real instant whatever the session time zone is.
/// The session here runs in Asia/Jerusalem (UTC+2 / UTC+3), not UTC.
/// </summary>
[Trait("Kind", "Integration")]
[Trait("DB", "Postgres")]
public class PostgresStoredAtTimeZoneTests : BaseIntegrationTests
{
    private const string STREAM_TYPE = "time-zone-stream";
    private const string EVENT_TYPE = "time-zone-event";

    public PostgresStoredAtTimeZoneTests(ITestOutputHelper output) :
        base(output, StoreType.Postgres)
    {
    }

    [Fact]
    public async Task StoredAt_SessionNotInUtc_IsTheRealInstant()
    {
        string connectionString = $"{StoreType.Postgres.GetConnectionString()};Timezone=Asia/Jerusalem";
        IEvDbStorageStreamAdapter adapter =
            EvDbPostgresStorageAdapterFactory.CreateStreamAdapter(_logger, connectionString, StorageContext, []);

        string streamId = Guid.NewGuid().ToString("N");
        var cursor = new EvDbStreamCursor(STREAM_TYPE, streamId, 0);
        var e = new EvDbEvent(EVENT_TYPE, DateTimeOffset.UtcNow, "time-zone-tests", cursor, Encoding.UTF8.GetBytes("{}"));
        var m = new EvDbMessage(EVENT_TYPE, EvDbChannelName.Default, EvDbShardName.Default, "time-zone-message", "json",
                                DateTimeOffset.UtcNow, "time-zone-tests", cursor, Encoding.UTF8.GetBytes("{}"));

        DateTimeOffset before = DateTimeOffset.UtcNow;
        await adapter.StoreStreamAsync([e], [m]);
        DateTimeOffset after = DateTimeOffset.UtcNow;

        EvDbEvent storedEvent = Assert.Single(await adapter.GetEventsAsync(new EvDbStreamCursor(STREAM_TYPE, streamId, 0)).ToListAsync());
        EvDbMessage storedMessage = Assert.Single(await adapter.GetMessagesAsync(EvDbShardName.Default, cursor, 0, 0).ToListAsync());

        AssertWithin(storedEvent.StoredAt, before, after);
        AssertWithin(storedMessage.StoredAt, before, after);
    }

    private static void AssertWithin(DateTimeOffset? storedAt, DateTimeOffset before, DateTimeOffset after)
    {
        Assert.NotNull(storedAt);
        // A few seconds of slack for the gap between this machine's clock and the database's.
        TimeSpan slack = TimeSpan.FromSeconds(5);
        Assert.InRange(storedAt!.Value.UtcDateTime, (before - slack).UtcDateTime, (after + slack).UtcDateTime);
    }
}
