using OpenTelemetry;
using System.Diagnostics;

namespace EvDb.Core.Tests;

[Trait("Kind", "UnitTest")]
public class TraceContextTests
{
    private static Activity StartActivity(string? baggageValue = "u 2")
    {
        var a = new Activity("trace-context-test");
        a.SetIdFormat(ActivityIdFormat.W3C);
        a.ActivityTraceFlags = ActivityTraceFlags.Recorded;
        a.AddBaggage("tenant", "t1");
        a.AddBaggage("user", baggageValue);
        a.TraceStateString = "vendor=x";
        a.Start();
        return a;
    }

    [Fact]
    public void FromActivity_captures_traceparent_and_baggage()
    {
        using var a = StartActivity();

        var ctx = EvDbTraceContext.FromActivity(a);

        var flags = ((byte)a.ActivityTraceFlags).ToString("x2");
        Assert.Equal($"00-{a.TraceId}-{a.SpanId}-{flags}", ctx.TraceParent);
        Assert.NotNull(ctx.Baggage);
        Assert.Contains("tenant=t1", ctx.Baggage);
        Assert.DoesNotContain("vendor=x", ctx.TraceParent);
        Assert.DoesNotContain("vendor=x", ctx.Baggage);
        Assert.False(ctx.IsEmpty);
    }

    [Fact]
    public void FromActivity_null_gives_empty()
    {
        var ctx = EvDbTraceContext.FromActivity(null);

        Assert.Null(ctx.TraceParent);
        Assert.Null(ctx.Baggage);
        Assert.True(ctx.IsEmpty);
        Assert.Equal(EvDbTraceContext.Empty, ctx);
    }

    [Fact]
    public void Round_trip_restores_context_and_baggage()
    {
        using var a = StartActivity();

        var ctx = EvDbTraceContext.FromActivity(a);

        var restored = ctx.ToActivityContext();
        Assert.Equal(a.TraceId, restored.TraceId);
        Assert.Equal(a.SpanId, restored.SpanId);
        Assert.Equal("u 2", ctx.ToBaggage().GetBaggage("user"));
    }

    [Fact]
    public void Baggage_with_reserved_characters_round_trips()
    {
        const string value = "a b,c;d=é";
        using var a = StartActivity(value);

        var ctx = EvDbTraceContext.FromActivity(a);

        Assert.Equal(value, ctx.ToBaggage().GetBaggage("user"));
    }

    [Fact]
    public void Outgoing_context_uses_stored_baggage_and_publish_span()
    {
        using var stored = StartActivity();
        var storedCtx = EvDbTraceContext.FromActivity(stored);
        using var publish = new Activity("publish");
        publish.SetIdFormat(ActivityIdFormat.W3C);
        publish.Start();

        var outgoing = storedCtx.ToOutgoingPropagationContext(publish);

        Assert.Equal(publish.Context, outgoing.ActivityContext);
        Assert.Equal("t1", outgoing.Baggage.GetBaggage("tenant"));
    }
}
