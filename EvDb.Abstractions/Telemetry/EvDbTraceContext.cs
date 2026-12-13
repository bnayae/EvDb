using OpenTelemetry;
using OpenTelemetry.Context.Propagation;
using System.Diagnostics;

namespace EvDb.Core;

/// <summary>
/// W3C trace context captured at append time: <c>traceparent</c> and <c>baggage</c>.
/// <c>tracestate</c> is intentionally never stored.
/// </summary>
/// <param name="TraceParent">W3C traceparent header value</param>
/// <param name="Baggage">W3C baggage header value</param>
public readonly record struct EvDbTraceContext(string? TraceParent, string? Baggage)
{
    private const string TraceParentKey = "traceparent";
    private const string BaggageKey = "baggage";

    // Not Propagators.DefaultTextMapPropagator: that is a no-op until the OTEL SDK is
    // initialized, and only the W3C traceparent/baggage keys are stored anyway.
    private static readonly TextMapPropagator DefaultPropagator =
        new CompositeTextMapPropagator([new TraceContextPropagator(), new BaggagePropagator()]);

    public static EvDbTraceContext Empty { get; } = default;

    public bool IsEmpty => string.IsNullOrEmpty(TraceParent) && string.IsNullOrEmpty(Baggage);

    #region FromActivity

    /// <summary>
    /// Capture traceparent and baggage from an activity.
    /// </summary>
    public static EvDbTraceContext FromActivity(Activity? activity, TextMapPropagator? propagator = null)
    {
        if (activity == null || activity.Context == default)
            return Empty;

        propagator ??= DefaultPropagator;

        OpenTelemetry.Baggage baggage = OpenTelemetry.Baggage.Current;
        if (activity.Baggage.Any())
        {
            Dictionary<string, string> items = activity.Baggage
                                                .Select(kvp => KeyValuePair.Create(kvp.Key, kvp.Value ?? string.Empty))
                                                .ToDictionary();
            baggage = OpenTelemetry.Baggage.Create(items);
        }

        var carrier = new Dictionary<string, string>();
        propagator.Inject(
            new PropagationContext(activity.Context, baggage),
            carrier,
            static (c, key, value) => c[key] = value);

        carrier.TryGetValue(TraceParentKey, out string? traceParent);
        carrier.TryGetValue(BaggageKey, out string? baggageValue);
        return new EvDbTraceContext(
                        string.IsNullOrEmpty(traceParent) ? null : traceParent,
                        string.IsNullOrEmpty(baggageValue) ? null : baggageValue);
    }

    #endregion //  FromActivity

    #region ToActivityContext

    public ActivityContext ToActivityContext(TextMapPropagator? propagator = null)
        => Extract(propagator).ActivityContext;

    #endregion //  ToActivityContext

    #region ToBaggage

    public OpenTelemetry.Baggage ToBaggage()
        => Extract(null).Baggage;

    #endregion //  ToBaggage

    private PropagationContext Extract(TextMapPropagator? propagator)
    {
        if (IsEmpty)
            return default;

        propagator ??= DefaultPropagator;
        var carrier = new Dictionary<string, string>();
        if (!string.IsNullOrEmpty(TraceParent))
            carrier[TraceParentKey] = TraceParent;
        if (!string.IsNullOrEmpty(Baggage))
            carrier[BaggageKey] = Baggage;

        return propagator.Extract(
            default,
            carrier,
            static (c, key) => c.TryGetValue(key, out var v) ? [v] : null);
    }
}
