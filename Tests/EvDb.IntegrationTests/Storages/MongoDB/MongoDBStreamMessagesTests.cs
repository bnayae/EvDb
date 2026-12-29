namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.MongoDB;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "MongoDB")]
public class MongoDBStreamMessagesTests : StreamMessagesBaseTests
{
    public MongoDBStreamMessagesTests(ITestOutputHelper output) :
        base(output, StoreType.MongoDB)
    {
    }

    protected override IEvDbStorageStreamAdapter CreateStreamAdapter(EvDbStorageContext context) =>
        EvDbMongoDBStorageAdapterFactory.CreateStreamAdapter(_logger, StoreType.MongoDB.GetConnectionString(), context, []);
}
