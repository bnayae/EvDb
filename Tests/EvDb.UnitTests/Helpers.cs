using EvDb.Core;
using EvDb.Core.Adapters;

namespace EvDb.UnitTests;

public static class Helpers
{
    public static void AssertTraceEquals(
        this EvDbMessageRecord messageRecord,
        EvDbTraceContext expected)
    {
        messageRecord.GetTraceContext().AssertTraceEquals(expected);
    }

    public static void AssertTraceEquals(
        this EvDbMessageRecord messageRecord,
        EvDbMessageRecord expected)
    {
        messageRecord.GetTraceContext().AssertTraceEquals(expected.GetTraceContext());
    }

    public static void AssertTraceEquals(
        this EvDbMessageRecord messageRecord,
        IEvDbMessageMeta expected)
    {
        messageRecord.GetTraceContext().AssertTraceEquals(expected.GetTraceContext());
    }

    public static void AssertTraceEquals(
        this IEvDbMessageMeta meta,
        EvDbTraceContext expected)
    {
        meta.GetTraceContext().AssertTraceEquals(expected);
    }

    public static void AssertTraceEquals(
        this EvDbTraceContext actual,
        EvDbTraceContext expected)
    {
        Assert.Equal(expected.TraceParent, actual.TraceParent);
        Assert.Equal(expected.Baggage, actual.Baggage);
    }
}
