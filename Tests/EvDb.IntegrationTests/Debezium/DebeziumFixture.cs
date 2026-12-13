// Ignore Spelling: Debezium

using Confluent.Kafka;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using EvDb.Adapters.Store.Postgres;
using EvDb.Core;
using EvDb.Core.Adapters;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Nodes;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace EvDb.IntegrationTests.Debezium;

/// <summary>
/// Postgres (logical replication), Kafka and Debezium Connect on one Docker network,
/// with the outbox EventRouter connector from <c>connector-postgres.json</c> registered
/// and streaming the EvDb outbox table.
/// </summary>
public sealed class DebeziumFixture : IAsyncLifetime
{
    public const string DEBEZIUM_IMAGE = "quay.io/debezium/connect:3.7";
    private const string POSTGRES_IMAGE = "postgres:17";
    private const string KAFKA_IMAGE = "confluentinc/cp-kafka:7.5.12";
    private const string POSTGRES_ALIAS = "postgres";
    // An extra Kafka listener; Testcontainers adds its host as a network alias.
    private const string KAFKA_IN_NETWORK = "kafka:19092";
    private const int CONNECT_PORT = 8083;
    private const string CONNECTOR_FILE = "Debezium/connector-postgres.json";
    private static readonly TimeSpan STARTUP_TIMEOUT = TimeSpan.FromMinutes(2);

    private readonly INetwork _network;
    private readonly PostgreSqlContainer _postgres;
    private readonly KafkaContainer _kafka;
    private readonly IContainer _connect;

    public DebeziumFixture()
    {
        _network = new NetworkBuilder().Build();

        JsonObject connectorConfig = ReadConnectorConfig();
        _postgres = new PostgreSqlBuilder(POSTGRES_IMAGE)
            .WithNetwork(_network)
            .WithNetworkAliases(POSTGRES_ALIAS)
            .WithDatabase(connectorConfig["database.dbname"]!.GetValue<string>())
            .WithUsername(connectorConfig["database.user"]!.GetValue<string>())
            .WithPassword(connectorConfig["database.password"]!.GetValue<string>())
            .WithCommand("-c", "wal_level=logical")
            .Build();

        _kafka = new KafkaBuilder(KAFKA_IMAGE)
            .WithNetwork(_network)
            .WithListener(KAFKA_IN_NETWORK)
            .Build();

        _connect = new ContainerBuilder(DEBEZIUM_IMAGE)
            .WithNetwork(_network)
            .WithEnvironment("BOOTSTRAP_SERVERS", KAFKA_IN_NETWORK)
            .WithEnvironment("GROUP_ID", "evdb-connect")
            .WithEnvironment("CONFIG_STORAGE_TOPIC", "evdb_connect_configs")
            .WithEnvironment("OFFSET_STORAGE_TOPIC", "evdb_connect_offsets")
            .WithEnvironment("STATUS_STORAGE_TOPIC", "evdb_connect_statuses")
            .WithPortBinding(CONNECT_PORT, true)
            .WithWaitStrategy(Wait.ForUnixContainer()
                                  .UntilHttpRequestIsSucceeded(r => r.ForPort(CONNECT_PORT)
                                                                      .ForPath("/connectors")))
            .Build();
    }

    /// <summary>
    /// The storage context whose outbox table is the connector's <c>table.include.list</c>
    /// (<c>public.debezium_outbox</c>). Both the attributed and the plain stream write to it.
    /// </summary>
    public EvDbStorageContext StorageContext { get; } =
        new EvDbStorageContext("evdb", "debezium", schema: "public");

    public string PostgresConnectionString => _postgres.GetConnectionString();

    public string KafkaBootstrapServers => _kafka.GetBootstrapAddress();

    /// <summary>
    /// The topic the EventRouter routes a channel to (the default
    /// <c>route.topic.replacement</c> is <c>outbox.event.${routedByValue}</c>).
    /// </summary>
    public static string TopicOf(string channel) => $"outbox.event.{channel}";

    public async Task InitializeAsync()
    {
        await _network.CreateAsync();
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());
        await AssertLogicalReplicationAsync();

        IEvDbStorageAdmin admin = PostgresStorageAdminFactory.Create(NullLogger.Instance,
                                                                     PostgresConnectionString,
                                                                     StorageContext,
                                                                     EvDbShardName.Default);
        await admin.CreateEnvironmentAsync();

        await _connect.StartAsync();
        await RegisterConnectorAsync();
    }

    public async Task DisposeAsync()
    {
        await _connect.DisposeAsync();
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
        await _network.DisposeAsync();
    }

    #region Consume

    /// <summary>
    /// Reads the routed topic from the beginning until a record keyed by
    /// <paramref name="key"/> arrives.
    /// </summary>
    public async Task<ConsumeResult<string, byte[]>> ConsumeAsync(string topic, string key, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        await WaitForTopicAsync(topic, cts.Token);

        using IConsumer<string, byte[]> consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = KafkaBootstrapServers,
            GroupId = Guid.NewGuid().ToString("N"),
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        }).Build();
        consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));

        while (!cts.IsCancellationRequested)
        {
            ConsumeResult<string, byte[]>? result = await Task.Run(() => consumer.Consume(TimeSpan.FromSeconds(1)));
            if (result?.Message?.Key == key)
                return result;
        }
        throw new TimeoutException($"No record keyed '{key}' arrived on '{topic}' within {timeout}.");
    }

    private async Task WaitForTopicAsync(string topic, CancellationToken cancellationToken)
    {
        using IAdminClient admin = new AdminClientBuilder(
                    new AdminClientConfig { BootstrapServers = KafkaBootstrapServers }).Build();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Metadata metadata = admin.GetMetadata(topic, TimeSpan.FromSeconds(5));
            if (metadata.Topics.Any(t => t.Topic == topic && t.Error.Code == ErrorCode.NoError
                                         && t.Partitions.Count > 0))
                return;
            await Task.Delay(500, cancellationToken);
        }
    }

    #endregion //  Consume

    #region Setup helpers

    private static JsonObject ReadConnectorConfig() => ReadConnector()["config"]!.AsObject();

    private static JsonObject ReadConnector()
    {
        string path = Path.Combine(AppContext.BaseDirectory, CONNECTOR_FILE);
        return JsonNode.Parse(File.ReadAllText(path))!.AsObject();
    }

    private async Task AssertLogicalReplicationAsync()
    {
        await using var conn = new NpgsqlConnection(PostgresConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SHOW wal_level", conn);
        string? walLevel = (string?)await cmd.ExecuteScalarAsync();
        if (walLevel != "logical")
            throw new InvalidOperationException($"Postgres wal_level is '{walLevel}', Debezium needs 'logical'.");
    }

    private async Task RegisterConnectorAsync()
    {
        JsonObject connector = ReadConnector();
        string name = connector["name"]!.GetValue<string>();
        JsonObject config = connector["config"]!.AsObject();
        string slot = config["slot.name"]!.GetValue<string>();

        using var http = new HttpClient
        {
            BaseAddress = new Uri($"http://{_connect.Hostname}:{_connect.GetMappedPublicPort(CONNECT_PORT)}")
        };
        using HttpResponseMessage response = await http.PostAsJsonAsync("/connectors", connector);
        if (!response.IsSuccessStatusCode)
            throw new InvalidOperationException(
                $"Registering the connector failed ({(int)response.StatusCode}): {await response.Content.ReadAsStringAsync()}");

        using var cts = new CancellationTokenSource(STARTUP_TIMEOUT);
        while (!await IsRunningAsync(http, name, cts.Token) || !await IsSlotActiveAsync(slot, cts.Token))
        {
            await Task.Delay(500, cts.Token);
        }
    }

    private static async Task<bool> IsRunningAsync(HttpClient http, string name, CancellationToken cancellationToken)
    {
        using HttpResponseMessage response = await http.GetAsync($"/connectors/{name}/status", cancellationToken);
        if (!response.IsSuccessStatusCode)
            return false;
        JsonElement status = await response.Content.ReadFromJsonAsync<JsonElement>(cancellationToken);
        string? connectorState = status.GetProperty("connector").GetProperty("state").GetString();
        JsonElement tasks = status.GetProperty("tasks");
        if (tasks.EnumerateArray().Any(t => t.GetProperty("state").GetString() == "FAILED"))
            throw new InvalidOperationException($"The Debezium connector task failed: {status}");
        return connectorState == "RUNNING"
               && tasks.GetArrayLength() > 0
               && tasks.EnumerateArray().All(t => t.GetProperty("state").GetString() == "RUNNING");
    }

    /// <summary>
    /// The connector streams once its replication slot is active; rows written before that
    /// would only arrive through the snapshot.
    /// </summary>
    private async Task<bool> IsSlotActiveAsync(string slot, CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(PostgresConnectionString);
        await conn.OpenAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(
            "SELECT active FROM pg_replication_slots WHERE slot_name = @slot", conn);
        cmd.Parameters.AddWithValue("slot", slot);
        object? active = await cmd.ExecuteScalarAsync(cancellationToken);
        return active is true;
    }

    #endregion //  Setup helpers
}
