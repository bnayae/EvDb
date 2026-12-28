namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.Postgres;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "Postgres")]
public class PostgresSnapshotCapTests : SnapshotCapBaseTests
{
    public PostgresSnapshotCapTests(ITestOutputHelper output) :
        base(output, StoreType.Postgres)
    {
    }

    protected override IEvDbStorageSnapshotAdapter CreateSnapshotAdapter(EvDbStorageContext context) =>
        EvDbPostgresStorageAdapterFactory.CreateSnapshotAdapter(_logger, StoreType.Postgres.GetConnectionString(), context);
}
