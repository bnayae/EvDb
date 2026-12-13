using EvDb.Core.Adapters;
using OpenTelemetry.Context.Propagation;
using System.Diagnostics;

namespace EvDb.Core;

public static class TelemetryPropagatorExtensions
{
    #region GetTraceContext

    /// <summary>
    /// The W3C trace context (traceparent and baggage) stored with the event.
    /// </summary>
    public static EvDbTraceContext GetTraceContext(this IEvDbEventMeta meta)
        => new EvDbTraceContext(meta.TraceParent, meta.Baggage);

    /// <summary>
    /// The W3C trace context (traceparent and baggage) stored with the message.
    /// </summary>
    public static EvDbTraceContext GetTraceContext(this EvDbMessageRecord message)
        => new EvDbTraceContext(message.TraceParent, message.Baggage);

    #endregion //  GetTraceContext

    #region ToOutgoingPropagationContext

    /// <summary>
    /// Build the context for an outgoing message: the publish activity's span
    /// with the baggage that was stored at append time.
    /// </summary>
    public static PropagationContext ToOutgoingPropagationContext(this EvDbTraceContext stored, Activity? publishActivity)
    {
        ActivityContext context = publishActivity?.Context ?? default;
        return new PropagationContext(context, stored.ToBaggage());
    }

    #endregion //  ToOutgoingPropagationContext
}
