// Ignore Spelling: Sql

namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.SqlServer;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "SqlServer")]
public class SqlServerSnapshotCapTests : SnapshotCapBaseTests
{
    public SqlServerSnapshotCapTests(ITestOutputHelper output) :
        base(output, StoreType.SqlServer)
    {
    }

    protected override IEvDbStorageSnapshotAdapter CreateSnapshotAdapter(EvDbStorageContext context) =>
        EvDbSqlServerStorageAdapterFactory.CreateSnapshotAdapter(_logger, StoreType.SqlServer.GetConnectionString(), context);
}
