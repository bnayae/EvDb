namespace EvDb.Core.Tests;

using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "TestingStreamStore")]
public class TestingStoreSnapshotCapTests : SnapshotCapBaseTests
{
    public TestingStoreSnapshotCapTests(ITestOutputHelper output) :
        base(output, StoreType.Testing)
    {
    }

    protected override IEvDbStorageSnapshotAdapter CreateSnapshotAdapter(EvDbStorageContext context) =>
        context.CreateSnapshotAdapter(TestingStreamStore);
}
