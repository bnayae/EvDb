// Ignore Spelling: Sql

namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.SqlServer;
using Microsoft.Data.SqlClient;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "SqlServer")]
public class SqlServerStorageAdapterLimitsTests : StorageAdapterLimitsBaseTests
{
    public SqlServerStorageAdapterLimitsTests(ITestOutputHelper output) :
        base(output, StoreType.SqlServer)
    {
    }

    protected override StoreAdapters CreateAdapters(EvDbStorageContext context)
    {
        // The shared test connection string turns MultipleActiveResultSets on, which hides
        // a reader left open while the next batch runs on the same connection. Production
        // connection strings usually leave it off, so these tests do too.
        var builder = new SqlConnectionStringBuilder(StoreType.SqlServer.GetConnectionString())
        {
            MultipleActiveResultSets = false
        };
        string connectionString = builder.ConnectionString;
        return new StoreAdapters(
            EvDbSqlServerStorageAdapterFactory.CreateStreamAdapter(_logger, connectionString, context, []),
            EvDbSqlServerStorageAdapterFactory.CreateSnapshotAdapter(_logger, connectionString, context));
    }
}
