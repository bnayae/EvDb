namespace EvDb.Core.Tests;

using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

[Trait("Kind", "Integration")]
[Trait("DB", "TestingStreamStore")]
public class TestingStoreTimeTravelTests : TimeTravelBaseTests
{
    public TestingStoreTimeTravelTests(ITestOutputHelper output) :
        base(output, StoreType.Testing)
    {
    }

    protected override IEvDbStorageStreamAdapter CreateStreamAdapter(EvDbStorageContext context) =>
        EvDbTestingStorageAdapterFactory.CreateStreamAdapter(context, TestingStreamStore);
}
