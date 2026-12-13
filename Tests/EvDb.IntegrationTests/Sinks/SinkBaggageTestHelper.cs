using EvDb.Core;
using EvDb.Core.Adapters;
using EvDb.Sinks;
using EvDb.Sinks.Internals;
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry;
using OpenTelemetry.Context.Propagation;
using System.Diagnostics;

namespace EvDb.IntegrationTests.Sinks;

/// <summary>
/// Shared arrangement for the "sinks forward the stored baggage" tests (D14).
/// </summary>
internal static class SinkBaggageTestHelper
{
    public const string StoredBaggage = "tenant=t1";

    /// <summary>
    /// Listen to every activity source so the sinks start a real publish span.
    /// </summary>
    public static ActivityListener ListenToAll()
    {
        // The sinks inject through the global propagator, which the OTEL SDK normally sets up.
        Sdk.SetDefaultTextMapPropagator(new CompositeTextMapPropagator(
                                [new TraceContextPropagator(), new BaggagePropagator()]));
        var listener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    /// <summary>
    /// A message that was stored inside an activity carrying baggage `tenant=t1`.
    /// </summary>
    public static EvDbMessage CreateStoredMessage(out string storedTraceParent)
    {
        using var source = new ActivitySource("EvDb.Tests.StoredMessage");
        using var activity = source.StartActivity("append")!;
        activity.AddBaggage("tenant", "t1");
        EvDbTraceContext stored = EvDbTraceContext.FromActivity(activity);
        storedTraceParent = stored.TraceParent!;

        var message = new EvDbMessage(
                            "test-event",
                            "test-channel",
                            "test-shard",
                            "test-message",
                            "json",
                            DateTimeOffset.UtcNow,
                            "tester",
                            new EvDbStreamCursor("test-stream", "1", 1),
                            "{}"u8.ToArray())
        {
            TraceParent = stored.TraceParent,
            Baggage = stored.Baggage
        };
        return message;
    }

    public static IEvDbTargetedMessagesSinkPublish Build(Action<IEvDbSinkRegistration> register)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var registration = new Registration(services);
        register(registration);
        var provider = services.BuildServiceProvider();
        return provider.GetRequiredKeyedService<IEvDbTargetedMessagesSinkPublish>(registration.Id);
    }

    private sealed class Registration(IServiceCollection services) : IEvDbSinkRegistration
    {
        public string Id { get; } = Guid.NewGuid().ToString("N");
        public IServiceCollection Services => services;
    }
}
