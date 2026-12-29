namespace EvDb.Core.Tests;

using System.Text;
using System.Text.Json;
using Xunit.Abstractions;

/// <summary>
/// Calls the snapshot adapter directly and checks the optional cap on
/// <see cref="IEvDbStorageSnapshotAdapter.GetSnapshotAsync"/>: the latest snapshot
/// at or before <c>maxOffset</c>, the latest snapshot without it.
/// View A of a fresh stream holds snapshots at offsets 10, 20 and 30.
/// </summary>
public abstract class SnapshotCapBaseTests : BaseIntegrationTests
{
    private const string STREAM_TYPE = "snapshot-cap-stream";
    private const string VIEW_A = "view-a";
    private const string VIEW_B = "view-b";

    private readonly Lazy<IEvDbStorageSnapshotAdapter> _adapter;

    protected SnapshotCapBaseTests(ITestOutputHelper output, StoreType storeType) :
        base(output, storeType)
    {
        _adapter = new Lazy<IEvDbStorageSnapshotAdapter>(() => CreateSnapshotAdapter(StorageContext));
    }

    private IEvDbStorageSnapshotAdapter Adapter => _adapter.Value;

    /// <summary>
    /// Creates the snapshot adapter under test.
    /// </summary>
    protected abstract IEvDbStorageSnapshotAdapter CreateSnapshotAdapter(EvDbStorageContext context);

    #region Helpers

    private static EvDbViewAddress NewAddress(string view = VIEW_A, string? streamId = null) =>
        new(STREAM_TYPE, streamId ?? Guid.NewGuid().ToString("N"), view);

    private static byte[] StateOf(long offset) => Encoding.UTF8.GetBytes($$"""{"o":{{offset}}}""");

    private async Task StoreAsync(EvDbViewAddress address, params long[] offsets)
    {
        foreach (long offset in offsets)
        {
            await Adapter.StoreSnapshotAsync(new EvDbStoredSnapshotData(address, offset, offset, StateOf(offset)));
        }
    }

    private static void AssertSnapshot(long expectedOffset, EvDbStoredSnapshotResult actual)
    {
        Assert.Equal(expectedOffset, actual.Offset);
        // Compare the JSON value, not the text: MongoDB round-trips the state through BSON.
        using JsonDocument state = JsonDocument.Parse(actual.State);
        Assert.Equal(expectedOffset, state.RootElement.GetProperty("o").GetInt64());
    }

    #endregion //  Helpers

    [Fact]
    public virtual async Task NoCap_ReturnsNewest()
    {
        EvDbViewAddress a = NewAddress();
        await StoreAsync(a, 10, 20, 30);

        EvDbStoredSnapshotResult result = await Adapter.GetSnapshotAsync(a);

        AssertSnapshot(30, result);
    }

    [Fact]
    public virtual async Task Cap_BetweenSnapshots_ReturnsLowerOne()
    {
        EvDbViewAddress a = NewAddress();
        await StoreAsync(a, 10, 20, 30);

        EvDbStoredSnapshotResult result = await Adapter.GetSnapshotAsync(a, maxOffset: 25);

        AssertSnapshot(20, result);
    }

    [Fact]
    public virtual async Task Cap_AtExactSnapshotOffset_ReturnsIt()
    {
        EvDbViewAddress a = NewAddress();
        await StoreAsync(a, 10, 20, 30);

        EvDbStoredSnapshotResult result = await Adapter.GetSnapshotAsync(a, maxOffset: 30);

        AssertSnapshot(30, result);
    }

    [Fact]
    public virtual async Task Cap_BelowAllSnapshots_ReturnsEmpty()
    {
        EvDbViewAddress a = NewAddress();
        await StoreAsync(a, 10, 20, 30);

        EvDbStoredSnapshotResult result = await Adapter.GetSnapshotAsync(a, maxOffset: 5);

        Assert.Equal(0, result.Offset);
    }

    [Fact]
    public virtual async Task Cap_NoSnapshots_ReturnsEmpty()
    {
        EvDbViewAddress a = NewAddress();
        await StoreAsync(a, 10, 20, 30);
        EvDbViewAddress b = NewAddress(VIEW_B, a.StreamId);

        EvDbStoredSnapshotResult result = await Adapter.GetSnapshotAsync(b, maxOffset: 25);

        Assert.Equal(0, result.Offset);
    }

    [Fact]
    public virtual async Task Cap_IgnoresOtherViewsAndStreams()
    {
        EvDbViewAddress a = NewAddress();
        await StoreAsync(a, 10, 20, 30);
        await StoreAsync(NewAddress(VIEW_B, a.StreamId), 22);
        await StoreAsync(NewAddress(VIEW_A), 24);

        EvDbStoredSnapshotResult result = await Adapter.GetSnapshotAsync(a, maxOffset: 25);

        AssertSnapshot(20, result);
    }

    [Fact]
    public virtual async Task Cap_Negative_Throws()
    {
        EvDbViewAddress a = NewAddress();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => Adapter.GetSnapshotAsync(a, maxOffset: -1));
    }
}
