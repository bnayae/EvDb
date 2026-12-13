using EvDb.Core;
using EvDb.Core.Adapters;
using EvDb.Core.Internals;
using FakeItEasy;
using Microsoft.Extensions.Logging;
using System.Collections.Immutable;

namespace EvDb.UnitTests;

[Trait("Kind", "UnitTest")]
public sealed class CloudEventComposeTests
{
    [Fact]
    public void Without_settings_stores_short_type_and_null_spec()
    {
        var stream = new TestStream();
        var context = new TestOutboxContext(stream, null);

        context.Append(new Deposit());

        EvDbMessage message = Assert.Single(stream.Pending);
        Assert.Equal("deposit", message.MessageType.ToString());
        Assert.Null(message.SpecVersion);
    }

    [Fact]
    public void With_settings_stores_full_type_and_spec()
    {
        var stream = new TestStream();
        var context = new TestOutboxContext(stream, new EvDbCloudEventSettings("com.my-comp.wallet", "1.0"));

        context.Append(new Deposit());

        EvDbMessage message = Assert.Single(stream.Pending);
        Assert.Equal("com.my-comp.wallet.deposit", message.MessageType.ToString());
        Assert.Equal("1.0", message.SpecVersion);
    }

    [Fact]
    public void Untyped_append_path_is_composed_too()
    {
        var stream = new TestStream();
        IEvDbOutboxProducerGeneric context = new TestOutboxContext(stream, new EvDbCloudEventSettings("com.my-comp.wallet", "1.0"));

        context.Append(new Deposit(), "channel", "shard");

        EvDbMessage message = Assert.Single(stream.Pending);
        Assert.Equal("com.my-comp.wallet.deposit", message.MessageType.ToString());
        Assert.Equal("1.0", message.SpecVersion);
    }

    [Fact]
    public void Spec_version_survives_the_record_round_trip()
    {
        var stream = new TestStream();
        IEvDbOutboxProducerGeneric context = new TestOutboxContext(stream, new EvDbCloudEventSettings("com.my-comp.wallet", "1.0"));
        context.Append(new Deposit(), "channel", "shard");
        EvDbMessage message = Assert.Single(stream.Pending);

        EvDbMessageRecord record = message;
        EvDbMessage back = record;

        Assert.Equal("1.0", record.SpecVersion);
        Assert.Equal("1.0", back.SpecVersion);
    }

    [Fact]
    public void MessageTypes_constant_equals_stored_type()
    {
        // The generated context of a real [EvDbCloudEvent("my-comp.com", Reverse)] stream
        var stream = new TestStream();
        var context = new CloudEvents.WalletOutboxContext(A.Fake<ILogger>(), stream, TestOutboxContext.CreateMeta());

        context.Append(new CloudEvents.Deposit(10));

        EvDbMessage message = Assert.Single(stream.Pending);
        Assert.Equal("com.my-comp.wallet.deposit", CloudEvents.WalletOutbox.MessageTypes.Deposit);
        Assert.Equal(CloudEvents.WalletOutbox.MessageTypes.Deposit, message.MessageType.ToString());
        Assert.Equal("1.0", message.SpecVersion);
    }

    private sealed record Deposit : IEvDbPayload
    {
        public string PayloadType => "deposit";
    }

    private sealed class TestStream : EvDbStream
    {
        public TestStream() : base(A.Fake<ILogger>(), CreateConfig(), ImmutableList<IEvDbViewStore>.Empty,
                                   A.Fake<IEvDbStorageStreamAdapter>(), "stream-1", 0)
        {
        }

        public IImmutableList<EvDbMessage> Pending => _pendingOutput;

        private static IEvDbStreamConfig CreateConfig()
        {
            var config = A.Fake<IEvDbStreamConfig>();
            A.CallTo(() => config.StreamType).Returns((EvDbStreamTypeName)"wallet");
            A.CallTo(() => config.TimeProvider).Returns(TimeProvider.System);
            return config;
        }
    }

    /// <summary>
    /// Hand-written stand-in for a generated outbox context; it is built with
    /// the same constructor arguments a generated context passes.
    /// </summary>
    private sealed class TestOutboxContext(EvDbStream stream, EvDbCloudEventSettings? settings)
        : EvDbOutboxContextBase(A.Fake<ILogger>(), EvDbMessageSerializationMode.Strict, stream, CreateMeta())
    {
        protected override IImmutableList<IEvDbOutboxSerializer> OutboxSerializers => ImmutableList<IEvDbOutboxSerializer>.Empty;

        protected override EvDbCloudEventSettings? CloudEventSettings => settings;

        /// <summary>
        /// Typed append, shaped like the generated typed overloads.
        /// </summary>
        public void Append(Deposit payload) =>
            ((IEvDbOutboxProducerGeneric)this).Append(payload, EvDbChannelName.Default, EvDbShardName.Default);

        public static IEvDbEventMeta CreateMeta()
        {
            var meta = A.Fake<IEvDbEventMeta>();
            A.CallTo(() => meta.CapturedBy).Returns("test");
            A.CallTo(() => meta.EventType).Returns((EvDbEventTypeName)"deposited");
            A.CallTo(() => meta.StreamCursor).Returns(new EvDbStreamCursor("wallet", "stream-1", 1));
            return meta;
        }
    }
}
