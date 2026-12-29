//HintName: EvDb.GeneratorTests/Factories/Interfaces/IEvDbDemoStreamFactory.g.cs
#nullable enable
#pragma warning disable CS8625 // Cannot convert null literal to non-nullable reference type.
#pragma warning disable CS0105 // Using directive appeared previously in this namespace
#pragma warning disable CS0108 // hides inherited member.

using System.Collections.Immutable;
using System.Text.Json;
// ####################  GENERATED AT: {scrubbed} ####################
using EvDb.Core;
namespace EvDb.GeneratorTests;

// ReSharper disable once UnusedType.Global

[System.CodeDom.Compiler.GeneratedCode("EvDb.SourceGenerator","{version}")]

public interface IEvDbDemoStreamFactory: IEvDbStreamFactory<IEvDbDemoStream>
{ 
    /// <summary>
    /// Travel through a stream's history, one step per event, starting at `startingOffset`.
    /// Each step holds the event, the views right after it, and the outbox messages it produced.
    /// Nothing is written to the storage.
    /// ⚠ the step's views are live: the same object on every step, folded in place on the next step.
    /// With selected views, the views that were not selected stay at their empty state.
    /// Cancelling while a storage read is in flight may throw `OperationCanceledException`;
    /// cancelling while waiting at the head of the stream (`ContinueWhenEmpty`) ends the enumeration quietly.
    /// </summary>
    /// <typeparam name="TId">The type of the stream identifier.</typeparam>
    /// <param name="streamId">
    /// The stream identifier.
    /// It's the dynamic part of the stream address along with the static part of `address` 
    /// </param>
    /// <param name="startingOffset">The offset of the first step (offsets start at 1).</param>
    /// <param name="options">The Time Travel options (`EvDbTimeTravelOptions.Default` when null).</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>One step per event: the event, the views right after it, and the messages it produced.</returns>
    IAsyncEnumerable<EvDbTimeTravelStep<EvDbDemoStreamViews>> GetTimeTravelAsync<TId>(
        TId streamId,
        long startingOffset,
        EvDbTimeTravelOptions? options = null,
        CancellationToken cancellationToken = default)
        where TId : notnull;
}
