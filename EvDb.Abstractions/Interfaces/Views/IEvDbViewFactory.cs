
using System.Text.Json;

namespace EvDb.Core;

public interface IEvDbViewFactory
{
    /// <summary>
    /// The view's storage name: its snapshot identity, also matched by Time Travel's
    /// <see cref="EvDbTimeTravelOptions.SelectedViews"/>.
    /// </summary>
    string ViewName { get; }

    IEvDbViewStore CreateEmpty(EvDbStreamAddress address,
        JsonSerializerOptions? options,
        TimeProvider? timeProvider = null);

    Task<IEvDbViewStore> GetAsync(
        EvDbViewAddress address,
        JsonSerializerOptions? options,
        TimeProvider? timeProvider = null,
        long? maxOffset = null,
        CancellationToken cancellationToken = default);
}
