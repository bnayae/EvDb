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
    /// A name is matched (ordinal) against the view's storage name, <see cref="IEvDbViewFactory.ViewName"/>
    /// (e.g. <c>"stats"</c>), not against the <c>{Stream}Views</c> property name (e.g. <c>ALL</c>).
    /// </summary>
    public IImmutableList<string> SelectedViews { get; init; } = ImmutableList<string>.Empty;

    /// <summary>
    /// What happens at the head of the stream. Default: complete.
    /// </summary>
    public EvDbContinuousFetchOptions Fetch { get; init; } = EvDbContinuousFetchOptions.CompleteIfEmpty;
}
