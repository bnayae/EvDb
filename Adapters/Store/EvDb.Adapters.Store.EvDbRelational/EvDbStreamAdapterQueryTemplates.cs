using Generator.Equals;

namespace EvDb.Core.Adapters;

/// <summary>
/// Queries permutation with a specific context
/// </summary>
[Equatable]
public readonly partial record struct EvDbStreamAdapterQueryTemplates
{
    /// <summary>
    /// Get events.
    /// </summary>
    public string GetLastOffset { get; init; }
    /// <summary>
    /// Get events.
    /// </summary>
    public string GetEvents { get; init; }
    /// <summary>
    /// Get messages.
    /// </summary>
    public string GetMessages { get; init; }
    /// <summary>
    /// Get a stream's messages by offset range.
    /// </summary>
    public string GetMessagesOfStream { get; init; }
    /// <summary>
    /// Check whether a shard's outbox table exists (a single boolean value).
    /// </summary>
    public string OutboxShardExists { get; init; }
    /// <summary>
    /// Save Events.
    /// </summary>
    public string SaveEvents { get; init; }
    /// <summary>
    /// Save into the outbox table.
    /// </summary>
    public string SaveToOutbox { get; init; }
}
