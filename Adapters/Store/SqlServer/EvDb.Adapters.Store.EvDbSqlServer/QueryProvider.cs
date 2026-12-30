using EvDb.Core;
using EvDb.Core.Adapters;
using static EvDb.Core.Adapters.Internals.EvDbStoreNames;

namespace EvDb.Adapters.Store.SqlServer;

internal static class QueryProvider
{
    public static EvDbStreamAdapterQueryTemplates CreateStreamQueries(EvDbStorageContext storageContext)
    {
        string schema = storageContext.Schema.HasValue
            ? $"{storageContext.Schema}."
            : string.Empty;
        string tblInitial = $"{schema}{storageContext.ShortId}";

        return new EvDbStreamAdapterQueryTemplates
        {
            GetLastOffset = $"""
                SELECT
                    {Fields.Event.Offset} as {Projection.Event.Offset}           
                FROM {tblInitial}events WITH (READCOMMITTEDLOCK)
                WHERE {Parameters.Event.StreamType} = {Parameters.Event.StreamType}
                    AND {Parameters.Event.StreamId} = {Parameters.Event.StreamId}
                Order BY {Fields.Event.Offset} DESC;
            """,
            GetEvents = $"""
                SELECT
                    {Fields.Event.StreamType} as {Projection.Event.StreamType},
                    {Fields.Event.StreamId} as {Projection.Event.StreamId},
                    {Fields.Event.Offset} as {Projection.Event.Offset},
                    {Fields.Event.EventType} as {Projection.Event.EventType},
                    {Fields.Event.CapturedAt} as {Projection.Event.CapturedAt},
                    {Fields.Event.StoredAt} as {Projection.Event.StoredAt},
                    {Fields.Event.CapturedBy} as {Projection.Event.CapturedBy},
                    {Fields.Event.TraceParent} as {Projection.Event.TraceParent},
                    {Fields.Event.Baggage} as {Projection.Event.Baggage},
                    {Fields.Event.Headers} as {Projection.Event.Headers},
                    {Fields.Event.Payload} as {Projection.Event.Payload}                  
                FROM {tblInitial}events WITH (READCOMMITTEDLOCK)
                WHERE {Fields.Event.StreamType} = {Parameters.Event.StreamType}
                    AND {Fields.Event.StreamId} = {Parameters.Event.StreamId}
                    AND {Fields.Event.Offset} >= {Parameters.Event.SinceOffset};
                """,
            GetMessages = $$"""
                SELECT TOP ({{Parameters.Message.BatchSize}})
                    {{Fields.Message.Id}} as {{Projection.Message.Id}},
                    {{Fields.Message.StreamType}} as {{Projection.Message.StreamType}},
                    {{Fields.Message.StreamId}} as {{Projection.Message.StreamId}},
                    {{Fields.Message.Offset}} as {{Projection.Message.Offset}},
                    {{Fields.Message.EventType}} as {{Projection.Message.EventType}},
                    {{Fields.Message.MessageType}} as {{Projection.Message.MessageType}},
                    {{Fields.Message.CapturedAt}} as {{Projection.Message.CapturedAt}},
                    {{Fields.Message.StoredAt}} as {{Projection.Message.StoredAt}},
                    {{Fields.Message.CapturedBy}} as {{Projection.Message.CapturedBy}},
                    {{Fields.Message.Channel}} as {{Projection.Message.Channel}},
                    {{Fields.Message.SerializeType}} as {{Projection.Message.SerializeType}},
                    {{Fields.Message.TraceParent}} as {{Projection.Message.TraceParent}},
                    {{Fields.Message.Baggage}} as {{Projection.Message.Baggage}},
                    {{Fields.Message.SpecVersion}} as {{Projection.Message.SpecVersion}},
                    {{Fields.Message.Payload}} as {{Projection.Message.Payload}}                  
                FROM {{tblInitial}}{0} WITH (READCOMMITTEDLOCK)                
                WHERE 
                    {{Fields.Message.StoredAt}} >= {{Parameters.Message.SinceDate}}
                    -- keyset: continue after the last message read, in the ORDER BY order
                    AND ({{Fields.Message.StoredAt}} > {{Parameters.Message.SinceDate}}
                         OR {{Parameters.Message.HasCursor}} = 0
                         OR {{Fields.Message.Offset}} > {{Parameters.Message.AfterOffset}}
                         OR ({{Fields.Message.Offset}} = {{Parameters.Message.AfterOffset}}
                             AND ({{Fields.Message.Channel}} > {{Parameters.Message.AfterChannel}}
                                  OR ({{Fields.Message.Channel}} = {{Parameters.Message.AfterChannel}}
                                      -- message_type is VARCHAR: compare as VARCHAR so the order matches ORDER BY
                                      AND ({{Fields.Message.MessageType}} > CAST({{Parameters.Message.AfterMessageType}} AS VARCHAR(MAX))
                                           OR ({{Fields.Message.MessageType}} = CAST({{Parameters.Message.AfterMessageType}} AS VARCHAR(MAX))
                                               AND {{Fields.Message.Id}} > {{Parameters.Message.AfterId}}))))))
                    AND {{Fields.Message.StoredAt}} < DATEADD(MICROSECOND, -1000, SYSDATETIMEOFFSET()) -- an instant, like stored_at; SYSDATETIME() is the server's local time without an offset
                    AND (
                        ISNULL({{Parameters.Message.Channels}}, '') = ''
                        OR {{Fields.Message.Channel}} IN {{Parameters.Message.Channels}}
                    )
                    AND (
                        ISNULL({{Parameters.Message.MessageTypes}}, '') = ''
                        OR {{Fields.Message.MessageType}} IN {{Parameters.Message.MessageTypes}}
                    )                         
                ORDER BY {{Fields.Message.StoredAt}} ASC, 
                         {{Fields.Message.Offset}} ASC, 
                         {{Fields.Message.Channel}} ASC, 
                         {{Fields.Message.MessageType}} ASC, 
                         {{Fields.Message.Id}} ASC;
                """,
            GetMessagesOfStream = $$"""
                SELECT
                    {{Fields.Message.Id}} as {{Projection.Message.Id}},
                    {{Fields.Message.StreamType}} as {{Projection.Message.StreamType}},
                    {{Fields.Message.StreamId}} as {{Projection.Message.StreamId}},
                    {{Fields.Message.Offset}} as {{Projection.Message.Offset}},
                    {{Fields.Message.EventType}} as {{Projection.Message.EventType}},
                    {{Fields.Message.MessageType}} as {{Projection.Message.MessageType}},
                    {{Fields.Message.CapturedAt}} as {{Projection.Message.CapturedAt}},
                    {{Fields.Message.StoredAt}} as {{Projection.Message.StoredAt}},
                    {{Fields.Message.CapturedBy}} as {{Projection.Message.CapturedBy}},
                    {{Fields.Message.Channel}} as {{Projection.Message.Channel}},
                    {{Fields.Message.SerializeType}} as {{Projection.Message.SerializeType}},
                    {{Fields.Message.TraceParent}} as {{Projection.Message.TraceParent}},
                    {{Fields.Message.Baggage}} as {{Projection.Message.Baggage}},
                    {{Fields.Message.SpecVersion}} as {{Projection.Message.SpecVersion}},
                    {{Fields.Message.Payload}} as {{Projection.Message.Payload}}
                FROM {{tblInitial}}{0} WITH (READCOMMITTEDLOCK)
                WHERE {{Fields.Message.StreamType}} = {{Parameters.Message.StreamType}}
                    AND {{Fields.Message.StreamId}} = {{Parameters.Message.StreamId}}
                    AND {{Fields.Message.Offset}} BETWEEN {{Parameters.Message.FromOffset}} AND {{Parameters.Message.ToOffset}}
                ORDER BY {{Fields.Message.Offset}} ASC,
                         {{Fields.Message.Channel}} ASC,
                         {{Fields.Message.MessageType}} ASC;
                """,
            OutboxShardExists = $$"""
                SELECT CASE WHEN OBJECT_ID('{{tblInitial}}{0}', 'U') IS NULL THEN 0 ELSE 1 END;
                """,
            // take a look at https://www.learndapper.com/saving-data/insert
            SaveEvents = $"{tblInitial}InsertEventsBatch_Events",
            SaveToOutbox = $$"""{{tblInitial}}InsertOutboxBatch_{0}"""
        };
    }

    public static EvDbSnapshotAdapterQueryTemplates CreateSnapshotQueries(EvDbStorageContext storageContext)
    {
        string tabInitial = storageContext.Id;

        return new EvDbSnapshotAdapterQueryTemplates
        {
            GetSnapshot = $"""
                SELECT {Fields.Snapshot.State} as {Projection.Snapshot.State}, 
                       {Fields.Snapshot.StoredAt} as {Projection.Snapshot.StoredAt}, 
                       {Fields.Snapshot.Offset} as {Projection.Snapshot.Offset}
                FROM {tabInitial}snapshot
                WHERE {Fields.Snapshot.StreamType} = {Parameters.Snapshot.StreamType}
                    AND {Fields.Snapshot.StreamId} = {Parameters.Snapshot.StreamId}
                    AND {Fields.Snapshot.ViewName} = {Parameters.Snapshot.ViewName}
                ORDER BY offset DESC
                OFFSET 0 ROWS FETCH FIRST 1 ROWS ONLY;
                """,
            GetSnapshotAtOrBefore = $"""
                SELECT {Fields.Snapshot.State} as {Projection.Snapshot.State}, 
                       {Fields.Snapshot.StoredAt} as {Projection.Snapshot.StoredAt}, 
                       {Fields.Snapshot.Offset} as {Projection.Snapshot.Offset}
                FROM {tabInitial}snapshot
                WHERE {Fields.Snapshot.StreamType} = {Parameters.Snapshot.StreamType}
                    AND {Fields.Snapshot.StreamId} = {Parameters.Snapshot.StreamId}
                    AND {Fields.Snapshot.ViewName} = {Parameters.Snapshot.ViewName}
                    AND {Fields.Snapshot.Offset} <= {Parameters.Snapshot.MaxOffset}
                ORDER BY offset DESC
                OFFSET 0 ROWS FETCH FIRST 1 ROWS ONLY;
                """,
            SaveSnapshot = $"""
            INSERT INTO {tabInitial}snapshot (
                        {Fields.Snapshot.Id},
                        {Fields.Snapshot.StreamType},
                        {Fields.Snapshot.StreamId},
                        {Fields.Snapshot.ViewName},
                        {Fields.Snapshot.Offset},
                        {Fields.Snapshot.State})
            VALUES (
                        {Parameters.Snapshot.Id},
                        {Parameters.Snapshot.StreamType},
                        {Parameters.Snapshot.StreamId},
                        {Parameters.Snapshot.ViewName},
                        {Parameters.Snapshot.Offset},
                        {Parameters.Snapshot.State})
            """
        };
    }
}
