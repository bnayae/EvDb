using System.Collections.Immutable;

namespace EvDb.Core;

/// <summary>
/// Options of a Time Travel.
/// </summary>
public readonly record struct EvDbTimeTravelOptions
{
    /// <summary>
    /// Initializes a new instance with the default values.
    /// </summary>
    public EvDbTimeTravelOptions() { }

    /// <summary>
    /// The default options.
    /// </summary>
    public static EvDbTimeTravelOptions Default { get; } = new EvDbTimeTravelOptions();

    /// <summary>
    /// Events per batch read from storage. Default 100.
    /// </summary>
    public int BatchSize { get; init; } = 100;

    /// <summary>
    /// View names to fold. Empty means all views.
    /// </summary>
    public IImmutableList<string> SelectedViews { get; init; } = ImmutableList<string>.Empty;

    /// <summary>
    /// What happens at the head of the stream. Default: complete.
    /// </summary>
    public EvDbContinuousFetchOptions Fetch { get; init; } = EvDbContinuousFetchOptions.CompleteIfEmpty;
}
