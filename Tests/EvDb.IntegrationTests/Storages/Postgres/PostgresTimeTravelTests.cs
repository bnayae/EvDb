namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.Postgres;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "Postgres")]
public class PostgresTimeTravelTests : TimeTravelBaseTests
{
    public PostgresTimeTravelTests(ITestOutputHelper output) :
        base(output, StoreType.Postgres)
    {
    }

    protected override IEvDbStorageStreamAdapter CreateStreamAdapter(EvDbStorageContext context) =>
        EvDbPostgresStorageAdapterFactory.CreateStreamAdapter(_logger, StoreType.Postgres.GetConnectionString(), context, []);
}
