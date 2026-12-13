// Ignore Spelling: Debezium

using Cocona;
using Confluent.Kafka;
using EvDb.Core;
using EvDb.IntegrationTests.CloudEvents;
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry;
using OpenTelemetry.Trace;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Xunit.Abstractions;

namespace EvDb.IntegrationTests.Debezium;

/// <summary>
/// Stock Debezium (outbox EventRouter, no custom code) turns an EvDb outbox row
/// into a binary-mode CloudEvent on Kafka.
/// </summary>
public sealed class DebeziumCloudEventsTests : IClassFixture<DebeziumFixture>, IDisposable
{
    private static readonly TimeSpan CONSUME_TIMEOUT = TimeSpan.FromSeconds(60);
    private static readonly Regex TRACE_PARENT = new("^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$");
    // RFC 3339 date-time: full date, 'T', full time with optional fraction, and 'Z' or an offset.
    private static readonly Regex RFC_3339 =
        new(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$");

    private readonly DebeziumFixture _fixture;
    private readonly ITestOutputHelper _output;
    private readonly ActivitySource _traceSource = new("Test.Debezium");
    private readonly TracerProvider _tracerProvider;

    public DebeziumCloudEventsTests(DebeziumFixture fixture, ITestOutputHelper output)
    {
        _fixture = fixture;
        _output = output;
        _tracerProvider = Sdk.CreateTracerProviderBuilder()
                             .SetSampler<AlwaysOnSampler>()
                             .AddSource(_traceSource.Name)
                             .Build();
    }

    [Fact]
    [Trait("Category", "Debezium")]
    public async Task Attributed_stream_arrives_as_binary_cloud_event()
    {
        string streamId = Guid.NewGuid().ToString();
        using (ServiceProvider sp = BuildServices(services =>
                    services.AddEvDb()
                            .AddWalletStreamFactory(c => c.UsePostgresStoreForEvDbStream(_fixture.PostgresConnectionString),
                                                    _fixture.StorageContext)))
        {
            IEvDbWalletStream stream = sp.GetRequiredService<IEvDbWalletStreamFactory>().Create(streamId);
            using Activity activity = StartActivityWithBaggage();
            await stream.AppendAsync(new WalletDeposited(100));
            await stream.StoreAsync();
        }

        ConsumeResult<string, byte[]> result = await _fixture.ConsumeAsync(
                                                    DebeziumFixture.TopicOf(WalletChannels.Accounting),
                                                    streamId,
                                                    CONSUME_TIMEOUT);
        Headers headers = result.Message.Headers;
        WriteHeaders(result);

        Assert.True(Guid.TryParse(Header(headers, "ce_id"), out _));
        Assert.Equal("wallet", Header(headers, "ce_source"));
        Assert.Equal("com.my-comp.wallet.deposit", Header(headers, "ce_type"));
        Assert.Equal(streamId, Header(headers, "ce_subject"));
        Assert.Equal("1.0", Header(headers, "ce_specversion"));
        Assert.Equal("application/json", Header(headers, "content-type"));
        Assert.Matches(TRACE_PARENT, Header(headers, "ce_traceparent"));
        Assert.Contains("tenant=t1", Header(headers, "baggage"));
        AssertRfc3339(Header(headers, "ce_time"));

        Assert.Equal(streamId, result.Message.Key);
        using JsonDocument payload = JsonDocument.Parse(result.Message.Value);
        Assert.Equal(100, payload.RootElement.GetProperty("Amount").GetInt32());
    }

    [Fact]
    [Trait("Category", "Debezium")]
    public async Task Plain_stream_has_short_type()
    {
        string streamId = Guid.NewGuid().ToString();
        using (ServiceProvider sp = BuildServices(services =>
                    services.AddEvDb()
                            .AddPlainWalletStreamFactory(c => c.UsePostgresStoreForEvDbStream(_fixture.PostgresConnectionString),
                                                         _fixture.StorageContext)))
        {
            IEvDbPlainWalletStream stream = sp.GetRequiredService<IEvDbPlainWalletStreamFactory>().Create(streamId);
            using Activity activity = StartActivityWithBaggage();
            await stream.AppendAsync(new PlainWalletDeposited(100));
            await stream.StoreAsync();
        }

        ConsumeResult<string, byte[]> result = await _fixture.ConsumeAsync(
                                                    DebeziumFixture.TopicOf(PlainWalletChannels.Accounting),
                                                    streamId,
                                                    CONSUME_TIMEOUT);
        Headers headers = result.Message.Headers;
        WriteHeaders(result);

        Assert.Equal("deposit", Header(headers, "ce_type"));
        Assert.Equal("plain-wallet", Header(headers, "ce_source"));
        Assert.Equal("application/json", Header(headers, "content-type"));
        AssertRfc3339(Header(headers, "ce_time"));

        // Observed with Debezium 3.7: a NULL spec_version column still produces the
        // ce_specversion header, with a null value (no bytes), not an absent header.
        IHeader specVersion = Assert.Single(headers, h => h.Key == "ce_specversion");
        Assert.Null(specVersion.GetValueBytes());

        Assert.Equal(streamId, result.Message.Key);
        using JsonDocument payload = JsonDocument.Parse(result.Message.Value);
        Assert.Equal(100, payload.RootElement.GetProperty("Amount").GetInt32());
    }

    public void Dispose()
    {
        _tracerProvider.Dispose();
        _traceSource.Dispose();
    }

    #region Helpers

    private static ServiceProvider BuildServices(Action<IServiceCollection> register)
    {
        IServiceCollection services = CoconaApp.CreateBuilder().Services;
        register(services);
        return services.BuildServiceProvider();
    }

    private Activity StartActivityWithBaggage()
    {
        Activity? activity = _traceSource.StartActivity("debezium-append");
        Assert.NotNull(activity);
        activity.AddBaggage("tenant", "t1");
        return activity;
    }

    private void WriteHeaders(ConsumeResult<string, byte[]> result)
    {
        _output.WriteLine($"topic: {result.Topic}, key: {result.Message.Key}");
        foreach (IHeader h in result.Message.Headers)
        {
            byte[]? bytes = h.GetValueBytes();
            string value = bytes is null ? "<null>" : $"'{Encoding.UTF8.GetString(bytes)}' ({bytes.Length} bytes)";
            _output.WriteLine($"{h.Key}: {value}");
        }
        _output.WriteLine($"value: {Encoding.UTF8.GetString(result.Message.Value)}");
    }

    private static string Header(Headers headers, string key)
    {
        IHeader header = Assert.Single(headers, h => h.Key == key);
        byte[]? value = header.GetValueBytes();
        Assert.NotNull(value);
        return Encoding.UTF8.GetString(value);
    }

    private static void AssertRfc3339(string value)
    {
        Assert.Matches(RFC_3339, value);
        Assert.True(DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture,
                                            DateTimeStyles.RoundtripKind, out _), value);
    }

    #endregion //  Helpers
}
