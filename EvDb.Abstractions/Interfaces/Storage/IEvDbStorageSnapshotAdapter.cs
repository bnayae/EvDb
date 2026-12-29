namespace EvDb.Core;

public interface IEvDbStorageSnapshotAdapter
{
    /// <summary>
    /// Gets the latest stored snapshot of the view, or an empty snapshot when none exists.
    /// </summary>
    /// <param name="viewAddress">The view address.</param>
    /// <param name="maxOffset">
    /// When set, the latest snapshot whose offset is at or below this value
    /// (<see cref="EvDbStoredSnapshotResult.Empty"/> when there is none).
    /// When <c>null</c>, the latest snapshot.
    /// </param>
    /// <param name="cancellation">The cancellation.</param>
    /// <returns>The snapshot, or <see cref="EvDbStoredSnapshotResult.Empty"/>.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxOffset"/> is negative.</exception>
    Task<EvDbStoredSnapshotResult> GetSnapshotAsync(
                                EvDbViewAddress viewAddress,
                                long? maxOffset = null,
                                CancellationToken cancellation = default);

    /// <summary>
    /// Store the view's state as a snapshot
    /// </summary>
    /// <param name="snapshotData">The snapshot's snapshotData and metadata</param>
    /// <param name="cancellation">The cancellation.</param>
    /// <returns></returns>
    Task StoreSnapshotAsync(
        EvDbStoredSnapshotData snapshotData,
        CancellationToken cancellation = default);
}
