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
}
