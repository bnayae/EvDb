using Generator.Equals;
using System.Diagnostics;

namespace EvDb.Core;

// TODO: [bnaya 2025-01-23] rename to EvDbStoredSnapshotResult

[Equatable]
[DebuggerDisplay("{State}, Offset:{Offset}, Stored At:{StoredAt}")]
public partial record EvDbStoredSnapshotResult(
            long Offset,
            DateTimeOffset? StoredAt,
            [property: OrderedEquality] byte[] State) : EvDbStoredSnapshotResultBase(Offset, StoredAt), IEvDbStoredSnapshot
{
    public EvDbStoredSnapshotResult() : this(0, null, Array.Empty<byte>()) { }

    public static readonly EvDbStoredSnapshotResult Empty = new EvDbStoredSnapshotResult(0, null, Array.Empty<byte>());
}
