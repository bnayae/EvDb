namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.Postgres;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "Postgres")]
public class PostgresStorageAdapterLimitsTests : StorageAdapterLimitsBaseTests
{
    public PostgresStorageAdapterLimitsTests(ITestOutputHelper output) :
        base(output, StoreType.Postgres)
    {
    }

    protected override StoreAdapters CreateAdapters(EvDbStorageContext context)
    {
        string connectionString = StoreType.Postgres.GetConnectionString();
        return new StoreAdapters(
            EvDbPostgresStorageAdapterFactory.CreateStreamAdapter(_logger, connectionString, context, []),
            EvDbPostgresStorageAdapterFactory.CreateSnapshotAdapter(_logger, connectionString, context));
    }
}
