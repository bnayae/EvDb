namespace EvDb.Core.Tests;

using EvDb.Adapters.Store.MongoDB;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "MongoDB")]
public class MongoDBSnapshotCapTests : SnapshotCapBaseTests
{
    public MongoDBSnapshotCapTests(ITestOutputHelper output) :
        base(output, StoreType.MongoDB)
    {
    }

    protected override IEvDbStorageSnapshotAdapter CreateSnapshotAdapter(EvDbStorageContext context) =>
        EvDbMongoDBStorageAdapterFactory.CreateSnapshotAdapter(_logger, StoreType.MongoDB.GetConnectionString(), context);
}
