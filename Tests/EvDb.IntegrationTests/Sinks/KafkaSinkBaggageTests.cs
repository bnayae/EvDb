using Confluent.Kafka;
using EvDb.Core;
using Microsoft.Extensions.DependencyInjection;
using Testcontainers.Kafka;
using Xunit;
using static EvDb.IntegrationTests.Sinks.SinkBaggageTestHelper;

namespace EvDb.IntegrationTests.Sinks;

/// <summary>
/// D14: the Kafka sink forwards the stored baggage, while traceparent
/// is the sink's own publish span.
/// </summary>
public class KafkaSinkBaggageTests : IAsyncLifetime
{
    private readonly KafkaContainer _kafka = new KafkaBuilder().Build();

    public Task InitializeAsync() => _kafka.StartAsync();

    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    [Fact]
    public async Task Kafka_Publishes_stored_baggage()
    {
        using var listener = ListenToAll();
        EvDbMessage message = CreateStoredMessage(out string storedTraceParent);
        string topic = $"baggage-test-{Guid.NewGuid():N}";

        using var producer = new ProducerBuilder<string, string>(
                new ProducerConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
        var sink = Build(r => r.SendToKafka(producer, topic));
        await sink.PublishMessageToSinkAsync(message, null, CancellationToken.None);

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            GroupId = Guid.NewGuid().ToString("N"),
            AutoOffsetReset = AutoOffsetReset.Earliest
        }).Build();
        consumer.Subscribe(topic);
        var result = consumer.Consume(TimeSpan.FromSeconds(30));
        Assert.NotNull(result);

        string Header(string key) => System.Text.Encoding.UTF8.GetString(result.Message.Headers.GetLastBytes(key));
        Assert.Contains("tenant=t1", Header("baggage"));
        string published = Header("traceparent");
        Assert.NotEmpty(published);
        Assert.NotEqual(storedTraceParent, published);
    }
}
