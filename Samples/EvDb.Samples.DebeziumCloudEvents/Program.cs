using EvDb.Adapters.Store.Postgres;
using EvDb.Core;
using EvDb.Core.Adapters;
using EvDb.Samples.DebeziumCloudEvents;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using System.Diagnostics;
using System.Net.Http.Json;
using System.Text.Json;

// Host ports are deliberately uncommon so the sample doesn't clash with a local Postgres/Kafka.
const string DEFAULT_CONNECTION =
    "Host=localhost;Port=55432;Database=evdb;Username=evdb;Password=evdb";
const string DEFAULT_CONNECT_URL = "http://localhost:58083";
const string CONNECTOR_NAME = "evdb-outbox";

string connectionString = Environment.GetEnvironmentVariable("EVDB_POSTGRES") ?? DEFAULT_CONNECTION;
string connectUrl = Environment.GetEnvironmentVariable("EVDB_CONNECT_URL") ?? DEFAULT_CONNECT_URL;

// The connector's table.include.list is public.debezium_outbox: "evdb" + "debezium" prefix.
var storageContext = new EvDbStorageContext("evdb", "debezium", schema: "public");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
CancellationToken ct = cts.Token;

// 1. The EvDb schema and outbox tables must exist before Debezium can capture the outbox table.
IEvDbStorageAdmin admin = PostgresStorageAdminFactory.Create(NullLogger.Instance,
                                                             connectionString,
                                                             storageContext,
                                                             EvDbShardName.Default);
// CreateEnvironmentAsync is not idempotent, so create only on the first run.
if (await TableExistsAsync(connectionString, "debezium_outbox", ct))
{
    Console.WriteLine("EvDb schema already exists.");
}
else
{
    await admin.CreateEnvironmentAsync(ct);
    Console.WriteLine("EvDb schema created.");
}

// 2. Rows written before the connector streams would only arrive through its snapshot,
//    so wait for the connector to be RUNNING (register it: see the README).
await WaitForConnectorAsync(connectUrl, ct);

// 3. Append a deposit every few seconds.
var services = new ServiceCollection();
services.AddLogging();
services.AddEvDb()
        .AddWalletStreamFactory(c => c.UsePostgresStoreForEvDbStream(connectionString), storageContext);
using ServiceProvider sp = services.BuildServiceProvider();

string streamId = Guid.NewGuid().ToString();
Console.WriteLine($"Appending to wallet stream {streamId} (Ctrl+C to stop).");
var factory = sp.GetRequiredService<IEvDbWalletStreamFactory>();
IEvDbWalletStream stream = factory.Create(streamId);
var random = new Random();

// EvDb stores the current trace context (ce_traceparent) and baggage with each message.
// Without a listener no Activity is created and both stay empty.
using var activitySource = new ActivitySource("EvDb.Samples.DebeziumCloudEvents");
using var listener = new ActivityListener
{
    ShouldListenTo = source => source.Name == activitySource.Name,
    Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
};
ActivitySource.AddActivityListener(listener);
try
{
    while (!ct.IsCancellationRequested)
    {
        int amount = random.Next(1, 500);
        using Activity? activity = activitySource.StartActivity("deposit");
        activity?.AddBaggage("tenant", "t1");
        await stream.AppendAsync(new WalletDeposited(amount));
        await stream.StoreAsync(ct);
        Console.WriteLine($"Deposited {amount} (stream offset {stream.StoredOffset}).");
        await Task.Delay(TimeSpan.FromSeconds(3), ct);
    }
}
catch (OperationCanceledException)
{
}

static async Task<bool> TableExistsAsync(string connectionString, string table, CancellationToken ct)
{
    await using var conn = new NpgsqlConnection(connectionString);
    await conn.OpenAsync(ct);
    await using var cmd = new NpgsqlCommand("SELECT to_regclass(@name) IS NOT NULL", conn);
    cmd.Parameters.AddWithValue("name", $"public.{table}");
    return (bool)(await cmd.ExecuteScalarAsync(ct))!;
}

static async Task WaitForConnectorAsync(string connectUrl, CancellationToken ct)
{
    using var http = new HttpClient { BaseAddress = new Uri(connectUrl) };
    Console.WriteLine($"Waiting for the Debezium connector '{CONNECTOR_NAME}' at {connectUrl} ...");
    bool hinted = false;
    while (true)
    {
        ct.ThrowIfCancellationRequested();
        try
        {
            using HttpResponseMessage response = await http.GetAsync($"/connectors/{CONNECTOR_NAME}/status", ct);
            if (response.IsSuccessStatusCode)
            {
                JsonElement status = await response.Content.ReadFromJsonAsync<JsonElement>(ct);
                JsonElement tasks = status.GetProperty("tasks");
                if (status.GetProperty("connector").GetProperty("state").GetString() == "RUNNING"
                    && tasks.GetArrayLength() > 0
                    && tasks.EnumerateArray().All(t => t.GetProperty("state").GetString() == "RUNNING"))
                {
                    Console.WriteLine("Connector is RUNNING.");
                    return;
                }
            }
            else if (!hinted)
            {
                hinted = true;
                Console.WriteLine("Connector not registered yet: run "
                                  + "'docker compose --profile connector up registrar' in another terminal.");
            }
        }
        catch (HttpRequestException)
        {
            // Kafka Connect is still starting.
        }
        await Task.Delay(TimeSpan.FromSeconds(2), ct);
    }
}
