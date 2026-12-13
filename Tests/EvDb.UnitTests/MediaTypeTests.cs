using EvDb.Core;
using EvDb.Core.Internals;
using FakeItEasy;
using Microsoft.Extensions.Logging;
using System.Collections.Immutable;

namespace EvDb.UnitTests;

[Trait("Kind", "UnitTest")]
public sealed class MediaTypeTests
{
    [Theory]
    [InlineData("json", "application/json")]
    [InlineData("JSON", "application/json")]
    [InlineData(" application/JSON ", "application/json")]
    [InlineData("Application/Vnd.X+Json", "application/vnd.x+json")]
    [InlineData("application/json; profile=A", "application/json; profile=A")]
    [InlineData("application/avro", "application/avro")]
    public void Normalize(string value, string expected) =>
        Assert.Equal(expected, EvDbMediaType.Normalize(value));

    [Theory]
    [InlineData("")]
    [InlineData("avro")]
    [InlineData("application/")]
    [InlineData("/json")]
    public void Normalize_rejects(string value)
    {
        var ex = Assert.Throws<ArgumentException>(() => EvDbMediaType.Normalize(value, typeof(MediaTypeTests)));

        Assert.Contains(nameof(MediaTypeTests), ex.Message);
    }

    [Theory]
    [InlineData("application/json", true)]
    [InlineData("application/vnd.x+json", true)]
    [InlineData("application/json; charset=utf-8", true)]
    [InlineData("application/avro", false)]
    [InlineData("text/plain", false)]
    public void IsJson(string mediaType, bool expected) =>
        Assert.Equal(expected, EvDbMediaType.IsJson(mediaType));

    [Fact]
    public void Default_outbox_message_stores_application_json()
    {
        var stream = new TestStream();
        IEvDbOutboxProducerGeneric context = new TestContext(stream, ImmutableList<IEvDbOutboxSerializer>.Empty);

        context.Append(new TestPayload(), "channel", "shard");

        EvDbMessage message = Assert.Single(stream.Pending);
        Assert.Equal("application/json", message.SerializeType);
    }

    [Fact]
    public void Serializer_json_is_normalized_to_application_json()
    {
        var stream = new TestStream();
        var serializer = new TestSerializer("JSON");
        IEvDbOutboxProducerGeneric context = new TestContext(stream, ImmutableList.Create<IEvDbOutboxSerializer>(serializer));

        context.Append(new TestPayload(), "channel", "shard");

        Assert.Equal("application/json", Assert.Single(stream.Pending).SerializeType);
    }

    [Fact]
    public void Serializer_with_invalid_media_type_is_rejected()
    {
        var stream = new TestStream();
        IEvDbOutboxProducerGeneric context = new TestContext(stream, ImmutableList.Create<IEvDbOutboxSerializer>(new TestSerializer("avro")));

        var ex = Assert.Throws<ArgumentException>(() => context.Append(new TestPayload(), "channel", "shard"));

        Assert.Contains(nameof(TestSerializer), ex.Message);
    }

    private sealed record TestPayload : IEvDbPayload
    {
        public string PayloadType => "test-payload";
    }

    private sealed class TestSerializer(string type) : IEvDbOutboxSerializer
    {
        public string SerializerType => type;
        public bool ShouldSerialize<T>(EvDbChannelName channel, EvDbShardName shardName, T payload) where T : IEvDbPayload => true;
        public byte[] Serialize<T>(EvDbChannelName channel, EvDbShardName shardName, T payload) where T : IEvDbPayload => [1, 2, 3];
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
            A.CallTo(() => config.StreamType).Returns((EvDbStreamTypeName)"test-stream");
            A.CallTo(() => config.TimeProvider).Returns(TimeProvider.System);
            return config;
        }
    }

    private sealed class TestContext(EvDbStream stream, IImmutableList<IEvDbOutboxSerializer> serializers)
        : EvDbOutboxContextBase(A.Fake<ILogger>(), EvDbMessageSerializationMode.Strict, stream, CreateMeta())
    {
        protected override IImmutableList<IEvDbOutboxSerializer> OutboxSerializers => serializers;

        private static IEvDbEventMeta CreateMeta()
        {
            var meta = A.Fake<IEvDbEventMeta>();
            A.CallTo(() => meta.CapturedBy).Returns("test");
            return meta;
        }
    }
}
