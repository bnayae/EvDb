using System.Collections.Immutable;
using System.Reflection;
using EvDb.Core;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Emit;
using Xunit;

namespace EvDb.SourceGenerator.Tests;

/// <summary>
/// The outbox shard list (<c>{Outbox}Base.ALL_SHARDS</c>), the stream factory's
/// <c>OutboxShards</c> override and the typed <c>GetTimeTravelAsync</c>.
/// </summary>
public class OutboxShardsGeneratorTests
{
    private const string FACTORY_FILE = "/WalletStreamFactory/Factories.g.cs";
    private const string OUTBOX_BASE_FILE = "/WalletOutboxBase.g.cs";
    private const string OUTBOX_SHARDS_OVERRIDE =
        "protected override IImmutableList<EvDbShardName> OutboxShards => EvDb.GeneratorTests.Wallet.WalletOutbox.ALL_SHARDS;";

    #region Snapshots

    [Fact]
    public Task Outbox_WithShards_snapshot()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletShardedStream());
        return Verify(run.Driver)
                    .IgnoreGeneratedResult(r => !r.HintName.EndsWith(OUTBOX_BASE_FILE, StringComparison.Ordinal)
                                                && !r.HintName.EndsWith(FACTORY_FILE, StringComparison.Ordinal));
    }

    #endregion // Snapshots

    #region ALL_SHARDS

    [Fact]
    public void Outbox_WithShards_EmitsAllShards()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletShardedStream());

        AssertCompiles(run);
        string outboxBase = GeneratedText(run, OUTBOX_BASE_FILE);
        Assert.Contains("public static readonly IImmutableList<EvDbShardName> ALL_SHARDS", outboxBase, StringComparison.Ordinal);
        Assert.Contains("WalletShards.Deposits", outboxBase, StringComparison.Ordinal);
        Assert.Contains("WalletShards.Withdrawals", outboxBase, StringComparison.Ordinal);
        Assert.Contains(OUTBOX_SHARDS_OVERRIDE, GeneratedText(run, FACTORY_FILE), StringComparison.Ordinal);

        Assert.Equal(["outbox", "deposits", "withdrawals"], LoadAllShards(run));
    }

    [Fact]
    public void Outbox_WithShards_AllShards_has_no_duplicates()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletShardedStream("""
            public static readonly EvDbShardName Default = "outbox";
            public static readonly EvDbShardName DepositsAgain = "deposits";
            """));

        AssertCompiles(run);
        Assert.Equal(["outbox", "deposits", "withdrawals"], LoadAllShards(run));
    }

    [Fact]
    public void Outbox_WithoutShards_AllShards_holds_the_default_shard()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream(string.Empty));

        AssertCompiles(run);
        Assert.Contains(OUTBOX_SHARDS_OVERRIDE, GeneratedText(run, FACTORY_FILE), StringComparison.Ordinal);
        Assert.Equal(["outbox"], LoadAllShards(run));
    }

    #endregion // ALL_SHARDS

    #region OutboxShards

    [Fact]
    public void Stream_without_outbox_does_not_override_OutboxShards()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.MinimalStream);

        AssertCompiles(run);
        Assert.DoesNotContain("OutboxShards", GeneratedText(run, "/DemoStreamFactory/Factories.g.cs"), StringComparison.Ordinal);
    }

    [Fact]
    public void Hand_written_outbox_does_not_override_OutboxShards()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletHandWrittenOutboxStream);

        AssertCompiles(run);
        Assert.DoesNotContain("OutboxShards", GeneratedText(run, FACTORY_FILE), StringComparison.Ordinal);
    }

    #endregion // OutboxShards

    #region Helpers

    private static void AssertCompiles(GeneratorRun run)
    {
        Assert.All(run.Result.Results, r => Assert.Null(r.Exception));
        Assert.Empty(run.GeneratorDiagnostics.Where(d => d.Severity == DiagnosticSeverity.Error));
        Assert.Empty(run.CompilationErrors);
    }

    private static string GeneratedText(GeneratorRun run, string hintNameSuffix) =>
        run.Result.Results
           .SelectMany(r => r.GeneratedSources)
           .Single(s => s.HintName.EndsWith(hintNameSuffix, StringComparison.Ordinal))
           .SourceText
           .ToString();

    /// <summary>Compiles the generated code and reads <c>WalletOutboxBase.ALL_SHARDS</c> at runtime.</summary>
    private static string[] LoadAllShards(GeneratorRun run)
    {
        using var pe = new MemoryStream();
        EmitResult emit = run.Output.Emit(pe);
        Assert.True(emit.Success, string.Join(Environment.NewLine, emit.Diagnostics));

        Assembly assembly = Assembly.Load(pe.ToArray());
        Type outboxBase = assembly.GetType("EvDb.GeneratorTests.Wallet.WalletOutboxBase", throwOnError: true)!;
        FieldInfo field = outboxBase.GetField("ALL_SHARDS", BindingFlags.Public | BindingFlags.Static)!;
        Assert.NotNull(field);
        var shards = (IImmutableList<EvDbShardName>)field.GetValue(null)!;
        return shards.Select(s => (string)s).ToArray();
    }

    #endregion // Helpers
}
