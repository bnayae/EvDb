// Ignore Spelling: Sql Mongo

namespace EvDb.Core.Tests;

using Cocona;
using EvDb.Core.Adapters;
using EvDb.IntegrationTests.CloudEvents;
using FakeItEasy;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

/// <summary>
/// An <c>[EvDbCloudEvent]</c> stream stores the composed CloudEvents type in
/// <c>message_type</c> and the spec version in <c>spec_version</c>.
/// </summary>
[Trait("Kind", "Integration")]
public sealed class CloudEventOutboxTests
{
    private readonly ILogger _logger = A.Fake<ILogger>();

    [Theory]
    [InlineData(StoreType.Postgres)]
    [InlineData(StoreType.SqlServer)]
    [InlineData(StoreType.MongoDB)]
    public async Task Attributed_stream_stores_cloud_event_columns(StoreType storeType)
    {
        EvDbStorageContext storageContext = CreateStorageContext(storeType);
        IEvDbStorageAdmin admin = StoreAdapterHelper.CreateStoreMigration(_logger, storeType, storageContext,
                                                    EvDbShardName.Default);
        await admin.CreateEnvironmentAsync();
        try
        {
            var services = CoconaApp.CreateBuilder().Services;
            services.AddEvDb()
                    .AddWalletStreamFactory(c => c.ChooseStoreAdapter(storeType, new EvDbStreamTestingStorage()),
                                            storageContext);
            services.AddEvDb().AddChangeStream(storeType, storageContext);
            using ServiceProvider sp = services.BuildServiceProvider();

            IEvDbWalletStreamFactory factory = sp.GetRequiredService<IEvDbWalletStreamFactory>();
            IEvDbWalletStream stream = factory.Create(Guid.NewGuid().ToString());
            await stream.AppendAsync(new WalletDeposited(100));
            await stream.StoreAsync();

            IEvDbChangeStream changeStream = sp.GetRequiredService<IEvDbChangeStream>();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var filter = EvDbMessageFilter.Create(DateTimeOffset.UtcNow.AddMinutes(-1))
                                          .AddMessageType(WalletOutbox.MessageTypes.Deposit);
            var records = new List<EvDbMessageRecord>();
            await foreach (var bag in changeStream.GetRecordsFromOutboxAsync(
                                            filter, EvDbContinuousFetchOptions.CompleteIfEmpty, cts.Token))
            {
                records.Add(bag.Value);
            }

            Assert.Equal(2, records.Count);
            Assert.Equal(2, records.Select(r => r.Id).Distinct().Count());
            Assert.Equivalent(new[] { WalletChannels.Accounting, WalletChannels.Notifications },
                              records.Select(r => r.Channel).ToArray());
            Assert.All(records, r =>
            {
                Assert.Equal("com.my-comp.wallet.deposit", r.MessageType);
                Assert.Equal("1.0", r.SpecVersion);
                Assert.Equal("application/json", r.SerializeType);
            });
        }
        finally
        {
            await admin.DestroyEnvironmentAsync();
        }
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
}
