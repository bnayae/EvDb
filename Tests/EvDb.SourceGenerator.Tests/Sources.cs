namespace EvDb.SourceGenerator.Tests;

/// <summary>
/// Input snippets for the generators. Kept close to Samples/EvDb.MinimalStructure so the
/// tests exercise the same shapes real consumers write.
/// </summary>
internal static class Sources
{
    public const string Event1 = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests;

        [EvDbDefineEventPayload("event-1")]
        public partial record Event1(int Id, string Name, int Capacity);
        """;

    public const string Event2 = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests;

        [EvDbDefineEventPayload("event-2")]
        public partial record Event2(int Id, int Value);
        """;

    public const string Events = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests;

        [EvDbAttachEventType<Event1>]
        [EvDbAttachEventType<Event2>]
        public partial interface IEvents
        {
        }
        """;

    public const string CountView = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests.Views.Count;

        [EvDbViewType<int, IEvents>("count")]
        internal partial class View
        {
            protected override int DefaultState { get; } = 0;

            protected override int Apply(int state, Event1 payload, IEvDbEventMeta meta) => state + 1;

            protected override int Apply(int state, Event2 payload, IEvDbEventMeta meta) => state + 1;
        }
        """;

    public const string StreamFactory = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests;

        [EvDbAttachView<Views.Count.View>("Count")]
        [EvDbStreamFactory<IEvents>("tests:generator")]
        public partial class DemoStreamFactory
        {
        }
        """;

    /// <summary>A full stream definition: events, event set, view and factory.</summary>
    public static readonly string[] MinimalStream = [Event1, Event2, Events, CountView, StreamFactory];
    #region Wallet (CloudEvents)

    public const string WalletEvents = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests.Wallet;

        [EvDbDefineEventPayload("deposited")]
        public partial record Deposited(int Amount);

        [EvDbAttachEventType<Deposited>]
        public partial interface IWalletEvents
        {
        }
        """;

    /// <summary>The two messages attached to the wallet outbox: <c>deposit</c> and <c>withdraw</c>.</summary>
    public static string WalletMessages(string depositType = "deposit") => $$"""
        using EvDb.Core;

        namespace EvDb.GeneratorTests.Wallet;

        [EvDbDefineMessagePayload("{{depositType}}")]
        public partial record Deposit(int Amount);

        [EvDbDefineMessagePayload("withdraw")]
        public partial record Withdraw(int Amount);
        """;

    public const string WalletOutbox = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests.Wallet;

        [EvDbAttachMessageType<Deposit>]
        [EvDbAttachMessageType<Withdraw>]
        [EvDbOutbox<WalletStreamFactory>]
        public partial class WalletOutbox
        {
        }
        """;

    /// <summary>The wallet stream factory, decorated with <paramref name="cloudEventAttribute"/> (none when empty).</summary>
    public static string WalletFactory(string cloudEventAttribute, string streamType = "wallet") => $$"""
        using EvDb.Core;

        namespace EvDb.GeneratorTests.Wallet;

        {{cloudEventAttribute}}
        [EvDbStreamFactory<IWalletEvents, WalletOutbox>("{{streamType}}")]
        public partial class WalletStreamFactory
        {
        }
        """;

    /// <summary>A full wallet stream with an outbox, the factory decorated with <paramref name="cloudEventAttribute"/>.</summary>
    public static string[] WalletStream(
        string cloudEventAttribute,
        string streamType = "wallet",
        string depositType = "deposit") =>
        [WalletEvents, WalletMessages(depositType), WalletOutbox, WalletFactory(cloudEventAttribute, streamType)];

    #endregion // Wallet (CloudEvents)

    #region Wallet (Shards)

    /// <summary>The wallet outbox shards: <c>deposits</c> and <c>withdrawals</c>, plus <paramref name="additionalShards"/>.</summary>
    public static string WalletShards(string additionalShards = "") => $$"""
        using EvDb.Core;

        namespace EvDb.GeneratorTests.Wallet;

        [EvDbOutboxShards]
        public abstract class WalletShards
        {
            public static readonly EvDbShardName Deposits = "deposits";
            public static readonly EvDbShardName Withdrawals = "withdrawals";
            {{additionalShards}}
        }
        """;

    public const string WalletShardedOutbox = """
        using EvDb.Core;

        namespace EvDb.GeneratorTests.Wallet;

        [EvDbAttachMessageType<Deposit>]
        [EvDbAttachMessageType<Withdraw>]
        [EvDbOutbox<WalletStreamFactory, WalletShards>]
        public partial class WalletOutbox
        {
        }
        """;

    /// <summary>A full wallet stream with a sharded outbox; <paramref name="additionalShards"/> are added to <c>WalletShards</c>.</summary>
    public static string[] WalletShardedStream(string additionalShards = "") =>
        [WalletEvents, WalletMessages(), WalletShards(additionalShards), WalletShardedOutbox, WalletFactory(string.Empty)];

    /// <summary>
    /// A wallet stream whose outbox is a hand-written <c>IEvDbOutboxProducer</c>
    /// (no <c>[EvDbOutbox]</c>), so there is no generated shard list.
    /// </summary>
    public static readonly string[] WalletHandWrittenOutboxStream =
    [
        WalletEvents,
        """
        using System.Collections.Immutable;
        using EvDb.Core;
        using Microsoft.Extensions.Logging;

        namespace EvDb.GeneratorTests.Wallet;

        public class WalletOutbox : IEvDbOutboxProducer
        {
            public WalletOutbox(ILogger logger, EvDbWalletStream stream)
            {
            }

            void IEvDbOutboxProducer.OnProduceOutboxMessages(EvDbEvent e, IImmutableList<IEvDbViewStore> views)
            {
            }
        }
        """,
        WalletFactory(string.Empty)
    ];

    #endregion // Wallet (Shards)
}
