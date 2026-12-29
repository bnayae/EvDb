// Ignore Spelling: Sql

namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.SqlServer;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "SqlServer")]
public class SqlServerStreamMessagesTests : StreamMessagesBaseTests
{
    public SqlServerStreamMessagesTests(ITestOutputHelper output) :
        base(output, StoreType.SqlServer)
    {
    }

    protected override IEvDbStorageStreamAdapter CreateStreamAdapter(EvDbStorageContext context) =>
        EvDbSqlServerStorageAdapterFactory.CreateStreamAdapter(_logger, StoreType.SqlServer.GetConnectionString(), context, []);
}
