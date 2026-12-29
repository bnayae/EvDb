namespace EvDb.Core.Tests;

[Trait("Kind", "UnitTest")]
public sealed class TimeTravelOptionsTests
{
    [Fact]
    public void Options_Default_Values()
    {
        var options = new EvDbTimeTravelOptions();

        Assert.Equal(100, options.BatchSize);
        Assert.Empty(options.SelectedViews);
        Assert.True(options.Fetch.CompleteWhenEmpty);

        var defaults = EvDbTimeTravelOptions.Default;
        Assert.Equal(options.BatchSize, defaults.BatchSize);
        Assert.Equal(options.SelectedViews.Count, defaults.SelectedViews.Count);
        Assert.Equal(options.Fetch.CompleteWhenEmpty, defaults.Fetch.CompleteWhenEmpty);
    }
}
