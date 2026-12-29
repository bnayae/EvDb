using System.Collections.Immutable;

namespace EvDb.Core;

/// <summary>
/// One step of a Time Travel: an event and the stream as it was right after it.
/// </summary>
/// <typeparam name="TViews">The stream's views type.</typeparam>
/// <param name="Event">The event that was just applied.</param>
/// <param name="Views">
/// The stream's views right after <paramref name="Event"/>.
/// </param>
/// <param name="Messages">The outbox messages produced by <paramref name="Event"/>.</param>
/// <remarks>
/// <paramref name="Views"/> is live: it is the same object on every step, folded in place
/// on the next step. Read it before advancing the enumeration, or copy what you need.
/// </remarks>
public readonly record struct EvDbTimeTravelStep<TViews>(
    EvDbEvent Event,
    TViews Views,
    IImmutableList<EvDbMessage> Messages);
