using EvDb.Core.Adapters;
using System.Diagnostics;

namespace EvDb.Core.Tests;

public static class EqualityHelpers
{
    public static void AssertTraceEquals(
        this EvDbMessageRecord messageRecord,
        Activity? expected)
    {
        messageRecord.AssertTraceEquals(EvDbTraceContext.FromActivity(expected));
    }

    public static void AssertTraceEquals(
        this EvDbMessageRecord messageRecord,
        EvDbTraceContext expected)
    {
        Assert.Equal(expected.TraceParent, messageRecord.TraceParent);
        Assert.Equal(expected.Baggage, messageRecord.Baggage);
    }

    public static void AssertTraceEquals(
        this EvDbMessageRecord messageRecord,
        EvDbMessageRecord expected)
    {
        messageRecord.AssertTraceEquals(expected.GetTraceContext());
    }

    /// <summary>
    /// Asserts that the stored trace context belongs to the caller's trace: same trace id as
    /// <paramref name="expected"/>, and that the stored baggage carries the caller's baggage items.
    /// The span id is deliberately not compared. When something listens to EvDb's own trace source
    /// (e.g. AddEvDbInstrumentation() in production, or another test's listener), the stored
    /// context is EvDb's child span (EvDb.StoreToOutbox), not the caller's span. Both are correct.
    /// </summary>
    public static void AssertSameTrace(
        this EvDbMessageRecord messageRecord,
        Activity expected)
    {
        EvDbTraceContext storedTrace = messageRecord.GetTraceContext();
        ActivityContext stored = storedTrace.ToActivityContext();
        Assert.NotEqual(default, stored.TraceId);
        Assert.Equal(expected.TraceId, stored.TraceId);

        OpenTelemetry.Baggage storedBaggage = storedTrace.ToBaggage();
        foreach (var (key, value) in expected.Baggage)
        {
            Assert.Equal(value, storedBaggage.GetBaggage(key));
        }
    }
}
