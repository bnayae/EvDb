using Dapper;
using EvDb.Core.Adapters;
using System.Data.Common;

using static EvDb.Core.Adapters.Internals.EvDbStoreNames;

namespace EvDb.Core.Tests;

internal static class RelationalOutboxTestHelper
{
    #region GetOutboxAsync

    public static async IAsyncEnumerable<EvDbMessageRecord> GetOutboxAsync(
        StoreType storeType,
        EvDbStorageContext storageContext,
        EvDbShardName shard)
    {
        #region var outboxQuery = ...

        string escape = storeType switch
        {
            StoreType.Postgres => "\"",
            _ => string.Empty
        };

        var outboxQuery = $$"""
                SELECT
                    {{Fields.Message.StreamType}} as {{Projection.Message.StreamType}},
                    {{Fields.Message.StreamId}} as {{Projection.Message.StreamId}},                    
                    {{escape}}{{Fields.Message.Offset}}{{escape}} as {{Projection.Message.Offset}},
                    {{Fields.Message.EventType}} as {{Projection.Message.EventType}},
                    {{Fields.Message.Channel}} as {{Projection.Message.Channel}},
                    {{Fields.Message.MessageType}} as {{Projection.Message.MessageType}},
                    {{Fields.Message.SerializeType}} as {{Projection.Message.SerializeType}},
                    {{Fields.Message.CapturedAt}} as {{Projection.Message.CapturedAt}},
                    {{Fields.Message.CapturedBy}} as {{Projection.Message.CapturedBy}},
                    {{Fields.Message.TraceParent}} as {{Projection.Message.TraceParent}},
                    {{Fields.Message.Baggage}} as {{Projection.Message.Baggage}},
                    {{Fields.Message.Payload}} as {{Projection.Message.Payload}}                  
                FROM 
                    {{storageContext.Id}}{0} 
                ORDER BY 
                    {{escape}}{{Fields.Message.Offset}}{{escape}}, 
                    {{Fields.Message.MessageType}};
                """;

        #endregion //  var outboxQuery = ...

        using var connection = StoreAdapterHelper.GetConnection(storeType, storageContext);
        await connection.OpenAsync();
        string query = string.Format(outboxQuery, shard);
        DbDataReader reader = await connection.ExecuteReaderAsync(query);
        var parser = reader.GetRowParser<EvDbMessageRecord>();
        while (await reader.ReadAsync())
        {
            EvDbMessageRecord e = parser(reader);
            yield return e;
        }
        await connection.CloseAsync();
    }

    #endregion //  GetOutboxAsync

    #region InsertOutboxAsync

    /// <summary>
    /// A raw outbox row; <see cref="StoredAt"/> is set explicitly so tests can make rows share one stored_at.
    /// </summary>
    public readonly record struct RawOutboxRow(
        Guid Id,
        string StreamType,
        string StreamId,
        long Offset,
        string Channel,
        string MessageType,
        DateTimeOffset StoredAt);

    /// <summary>
    /// Writes outbox rows directly (bypassing the stream), with the stored_at each row carries.
    /// </summary>
    public static async Task InsertOutboxAsync(
        StoreType storeType,
        EvDbStorageContext storageContext,
        EvDbShardName shard,
        IEnumerable<RawOutboxRow> rows)
    {
        string escape = storeType switch
        {
            StoreType.Postgres => "\"",
            _ => string.Empty
        };

        string insert = $"""
                INSERT INTO {storageContext.Id}{shard} (
                    {Fields.Message.Id},
                    {Fields.Message.StreamType},
                    {Fields.Message.StreamId},
                    {escape}{Fields.Message.Offset}{escape},
                    {Fields.Message.EventType},
                    {Fields.Message.Channel},
                    {Fields.Message.MessageType},
                    {Fields.Message.SerializeType},
                    {Fields.Message.CapturedBy},
                    {Fields.Message.CapturedAt},
                    {Fields.Message.StoredAt},
                    {Fields.Message.Payload})
                VALUES (
                    @Id, @StreamType, @StreamId, @Offset, 'raw-event', @Channel, @MessageType,
                    'json', 'test', @StoredAt, @StoredAt, @Payload);
                """;

        byte[] payload = "{}"u8.ToArray();
        using var connection = StoreAdapterHelper.GetConnection(storeType, storageContext);
        await connection.OpenAsync();
        await connection.ExecuteAsync(insert, rows.Select(r => new
        {
            r.Id,
            r.StreamType,
            r.StreamId,
            r.Offset,
            r.Channel,
            r.MessageType,
            r.StoredAt,
            Payload = payload
        }));
        await connection.CloseAsync();
    }

    #endregion //  InsertOutboxAsync
}
