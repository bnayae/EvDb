// Ignore Spelling: Sql Mongo

namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.Internals;
using EvDb.Adapters.Store.MongoDB;
using EvDb.Adapters.Store.Postgres;
using EvDb.Adapters.Store.SqlServer;
using EvDb.Core.Adapters;
using EvDb.Scenes;
using EvDb.UnitTests;
using FakeItEasy;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using OpenTelemetry;
using OpenTelemetry.Trace;
using System.Diagnostics;
using static EvDb.Core.Adapters.Internals.EvDbStoreNames;

/// <summary>
/// The stored trace context is split into the W3C <c>traceparent</c> and <c>baggage</c> values,
/// in the events table and in the outbox; <c>tracestate</c> is never stored.
/// </summary>
/// <remarks>
/// Runs in the non-parallel "otel" collection: a process-wide listener on EvDb's own sources
/// (registered by other tests) would make the store span a sampled root and give a traceparent
/// even when the caller has no activity.
/// </remarks>
[Collection("otel")]
[Trait("Kind", "Integration:otel")]
public sealed class TraceSplitTests : IDisposable
{
    private const string TRACE_STATE_TOKEN = "tracesplitvendor";
    private const string TRACE_STATE = $"{TRACE_STATE_TOKEN}=opaque42";
    private const string BAGGAGE_KEY = "tenant";
    private const string BAGGAGE_VALUE = "acme";

    private readonly ILogger _logger = A.Fake<ILogger>();
    private readonly ActivitySource _traceSource = new ActivitySource("Test.TraceSplit");
    private readonly TracerProvider _tracerProvider;

    public TraceSplitTests()
    {
        _tracerProvider = Sdk.CreateTracerProviderBuilder()
                             .SetSampler<AlwaysOnSampler>()
                             .AddSource(_traceSource.Name)
                             .Build();
    }

    [Theory]
    [InlineData(StoreType.Postgres)]
    [InlineData(StoreType.SqlServer)]
    [InlineData(StoreType.MongoDB)]
    public async Task Stores_traceparent_and_baggage_without_tracestate(StoreType storeType)
    {
        EvDbStorageContext storageContext = CreateStorageContext(storeType);
        IEvDbStorageAdmin admin = await CreateEnvironmentAsync(storeType, storageContext);
        try
        {
            ActivityTraceId traceId;
            EvDbStreamAddress address;
            using (Activity? activity = _traceSource.StartActivity("trace-split"))
            {
                Assert.NotNull(activity);
                activity.TraceStateString = TRACE_STATE;
                activity.AddBaggage(BAGGAGE_KEY, BAGGAGE_VALUE);
                traceId = activity.TraceId;

                address = await SaveStreamAsync(storeType, storageContext);
            }

            EvDbEvent[] events = await ReadEventsAsync(storeType, storageContext, address);
            EvDbMessageRecord[] messages = await ReadOutboxAsync(storeType, storageContext);

            Assert.NotEmpty(events);
            Assert.NotEmpty(messages);
            foreach (EvDbEvent e in events)
            {
                AssertTrace(e.TraceParent, e.Baggage, traceId);
            }
            foreach (EvDbMessageRecord m in messages)
            {
                AssertTrace(m.TraceParent, m.Baggage, traceId);
            }

            if (storeType == StoreType.MongoDB)
            {
                foreach (BsonDocument doc in await ReadRawMongoOutboxAsync(storageContext))
                {
                    Assert.False(doc.Contains("tracestate"));
                    Assert.DoesNotContain(TRACE_STATE_TOKEN, doc.ToJson());
                }
            }
        }
        finally
        {
            await admin.DestroyEnvironmentAsync();
        }
    }

    [Theory]
    [InlineData(StoreType.Postgres)]
    [InlineData(StoreType.SqlServer)]
    [InlineData(StoreType.MongoDB)]
    public async Task Stores_nulls_without_activity(StoreType storeType)
    {
        EvDbStorageContext storageContext = CreateStorageContext(storeType);
        IEvDbStorageAdmin admin = await CreateEnvironmentAsync(storeType, storageContext);
        try
        {
            Activity.Current = null;

            EvDbStreamAddress address = await SaveStreamAsync(storeType, storageContext);

            EvDbEvent[] events = await ReadEventsAsync(storeType, storageContext, address);
            EvDbMessageRecord[] messages = await ReadOutboxAsync(storeType, storageContext);

            Assert.NotEmpty(events);
            Assert.NotEmpty(messages);
            Assert.All(events, e =>
            {
                Assert.Null(e.TraceParent);
                Assert.Null(e.Baggage);
            });
            Assert.All(messages, m =>
            {
                Assert.Null(m.TraceParent);
                Assert.Null(m.Baggage);
            });

            if (storeType == StoreType.MongoDB)
            {
                foreach (BsonDocument doc in await ReadRawMongoOutboxAsync(storageContext))
                {
                    Assert.False(doc.Contains(Fields.Message.TraceParent));
                    Assert.False(doc.Contains(Fields.Message.Baggage));
                }
            }
        }
        finally
        {
            await admin.DestroyEnvironmentAsync();
        }
    }

    #region Helpers

    private static void AssertTrace(string? traceParent, string? baggage, ActivityTraceId traceId)
    {
        Assert.NotNull(traceParent);
        Assert.NotNull(baggage);

        var stored = new EvDbTraceContext(traceParent, baggage);
        Assert.Equal(traceId, stored.ToActivityContext().TraceId);
        Assert.Equal(BAGGAGE_VALUE, stored.ToBaggage().GetBaggage(BAGGAGE_KEY));

        Assert.DoesNotContain(TRACE_STATE_TOKEN, traceParent);
        Assert.DoesNotContain(TRACE_STATE_TOKEN, baggage);
    }

    private static EvDbStorageContext CreateStorageContext(StoreType storeType)
    {
        EvDbSchemaName schema = storeType switch
        {
            StoreType.SqlServer => "dbo",
            StoreType.Postgres => "public",
            StoreType.MongoDB => "default",
            _ => EvDbSchemaName.Empty
        };
        EvDbDatabaseName dbName = storeType switch
        {
            StoreType.SqlServer => "master",
            StoreType.Postgres => "tests",
            StoreType.MongoDB => "tests",
            _ => EvDbDatabaseName.Empty
        };
        return new EvDbTestStorageContext(schema, dbName);
    }

    private async Task<IEvDbStorageAdmin> CreateEnvironmentAsync(StoreType storeType, EvDbStorageContext storageContext)
    {
        IEvDbStorageAdmin admin = StoreAdapterHelper.CreateStoreMigration(_logger, storeType, storageContext,
                                                    OutboxShards.MessagingVip,
                                                    OutboxShards.Messaging,
                                                    OutboxShards.Commands,
                                                    EvDbNoViewsOutbox.DEFAULT_SHARD_NAME,
                                                    EvDbShardName.Default);
        await admin.CreateEnvironmentAsync();
        return admin;
    }

    private static async Task<EvDbStreamAddress> SaveStreamAsync(StoreType storeType, EvDbStorageContext storageContext)
    {
        IEvDbSchoolStream stream = await storageContext
                            .GivenLocalStreamWithPendingEvents(storeType, new EvDbStreamTestingStorage())
                            .WhenStreamIsSavedAsync();
        return stream.StreamAddress;
    }

    private async Task<EvDbEvent[]> ReadEventsAsync(StoreType storeType,
                                                   EvDbStorageContext storageContext,
                                                   EvDbStreamAddress address)
    {
        string connectionString = StoreAdapterHelper.GetConnectionString(storeType);
        IEvDbStorageStreamAdapter reader = storeType switch
        {
            StoreType.SqlServer => EvDbSqlServerStorageAdapterFactory.CreateStreamAdapter(_logger, connectionString, storageContext, []),
            StoreType.Postgres => EvDbPostgresStorageAdapterFactory.CreateStreamAdapter(_logger, connectionString, storageContext, []),
            StoreType.MongoDB => EvDbMongoDBStorageAdapterFactory.CreateStreamAdapter(_logger, connectionString, storageContext, []),
            _ => throw new NotSupportedException(storeType.ToString())
        };
        var events = await reader.GetEventsAsync(new EvDbStreamCursor(address)).ToEnumerableAsync();
        return events.ToArray();
    }

    private static async Task<EvDbMessageRecord[]> ReadOutboxAsync(StoreType storeType, EvDbStorageContext storageContext)
    {
        IAsyncEnumerable<EvDbMessageRecord> records = storeType == StoreType.MongoDB
            ? storageContext.GetOutboxFromMongoDBAsync(EvDbShardName.Default)
            : RelationalOutboxTestHelper.GetOutboxAsync(storeType, storageContext, EvDbShardName.Default);
        var result = await records.ToEnumerableAsync();
        return result.ToArray();
    }

    private static async Task<BsonDocument[]> ReadRawMongoOutboxAsync(EvDbStorageContext storageContext)
    {
        var client = new MongoClient(StoreType.MongoDB.GetConnectionString());
        var db = client.GetDatabase(storageContext.DatabaseName);
        var collection = db.GetCollection<BsonDocument>($"{storageContext.CalcCollectionPrefix()}outbox");
        List<BsonDocument> docs = await collection.Find(new BsonDocument()).ToListAsync();
        Assert.NotEmpty(docs);
        return docs.ToArray();
    }

    #endregion //  Helpers

    public void Dispose()
    {
        _tracerProvider.Dispose();
        _traceSource.Dispose();
    }
}
