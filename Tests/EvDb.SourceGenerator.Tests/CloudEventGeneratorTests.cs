using EvDb.SourceGenerator.Helpers;
using Microsoft.CodeAnalysis;
using Xunit;

namespace EvDb.SourceGenerator.Tests;

/// <summary>
/// The <c>[EvDbCloudEvent]</c> attribute on a stream factory: the generated
/// <c>CloudEventSettings</c> override, the <c>MessageTypes</c> constants and the diagnostics.
/// </summary>
public class CloudEventGeneratorTests
{
    private const string KeepWithStreamType = """[EvDbCloudEvent("com.my-comp")]""";
    private const string KeepNone = """[EvDbCloudEvent("com.my-comp", TypeBehavior = CloudEventTypeBehavior.None)]""";
    private const string ReverseWithStreamType = """[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]""";
    private const string ReverseNone = """[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse, TypeBehavior = CloudEventTypeBehavior.None)]""";
    private const string ReverseSingleSegment = """[EvDbCloudEvent("acme", CloudEventDomainFormatter.Reverse)]""";
    private const string CustomSpecVersion = """[EvDbCloudEvent("com.my-comp", SpecVersion = "1.1")]""";

    public static TheoryData<string> SnapshotAttributes =>
    [
        string.Empty,
        KeepWithStreamType,
        KeepNone,
        ReverseWithStreamType,
        ReverseNone,
        ReverseSingleSegment,
        CustomSpecVersion,
    ];

    #region Snapshots

    [Fact]
    public Task No_attribute_snapshot() => VerifyWallet(string.Empty);

    [Fact]
    public Task Keep_WithStreamType_snapshot() => VerifyWallet(KeepWithStreamType);

    [Fact]
    public Task Keep_None_snapshot() => VerifyWallet(KeepNone);

    [Fact]
    public Task Reverse_WithStreamType_snapshot() => VerifyWallet(ReverseWithStreamType);

    [Fact]
    public Task Reverse_None_snapshot() => VerifyWallet(ReverseNone);

    [Fact]
    public Task Reverse_single_segment_snapshot() => VerifyWallet(ReverseSingleSegment);

    [Fact]
    public Task Custom_spec_version_snapshot() => VerifyWallet(CustomSpecVersion);

    /// <summary>
    /// Snapshots only the generated outbox context (the CloudEvents settings) and the
    /// user's partial outbox (the <c>MessageTypes</c> constants).
    /// </summary>
    private static Task VerifyWallet(string cloudEventAttribute)
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream(cloudEventAttribute));
        return Verify(run.Driver)
                    .IgnoreGeneratedResult(r => !r.HintName.EndsWith("/WalletOutbox.g.cs", StringComparison.Ordinal)
                                                && !r.HintName.EndsWith("/WalletOutboxContext.g.cs", StringComparison.Ordinal));
    }

    #endregion // Snapshots

    #region Compiles

    [Theory]
    [MemberData(nameof(SnapshotAttributes))]
    public void Attributed_outbox_compiles(string cloudEventAttribute)
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream(cloudEventAttribute));

        Assert.All(run.Result.Results, r => Assert.Null(r.Exception));
        Assert.Empty(run.GeneratorDiagnostics);
        Assert.Empty(run.CompilationErrors);
    }

    #endregion // Compiles

    #region Diagnostics

    [Theory]
    [InlineData("1bad")]
    [InlineData("a..b")]
    [InlineData("a.")]
    public void Invalid_domain_is_an_error(string domain)
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream($$"""[EvDbCloudEvent("{{domain}}")]"""));

        AssertSingleDiagnostic(run, EvDbErrorsNumbers.InvalidCloudEventDomain, DiagnosticSeverity.Error);
    }

    [Fact]
    public void Empty_spec_version_is_an_error()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream("""[EvDbCloudEvent("com.my-comp", SpecVersion = "")]"""));

        AssertSingleDiagnostic(run, EvDbErrorsNumbers.EmptyCloudEventSpecVersion, DiagnosticSeverity.Error);
    }

    [Fact]
    public void Stream_type_with_colon_is_an_error()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream(KeepWithStreamType, streamType: "wallet:v2"));

        AssertSingleDiagnostic(run, EvDbErrorsNumbers.StreamTypeNotValidInCloudEventType, DiagnosticSeverity.Error);
    }

    [Fact]
    public void Stream_type_with_colon_is_valid_without_the_stream_type()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream(KeepNone, streamType: "wallet:v2"));

        Assert.Empty(run.GeneratorDiagnostics);
        Assert.Empty(run.CompilationErrors);
    }

    [Fact]
    public void Too_long_type_is_an_error()
    {
        // prefix (247) + "." + "withdraw" (8) = 256 > 255, while "deposit" (7) still fits at 255.
        string domain = new('a', 247);
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream(
            $$"""[EvDbCloudEvent("{{domain}}", TypeBehavior = CloudEventTypeBehavior.None)]"""));

        AssertSingleDiagnostic(run, EvDbErrorsNumbers.CloudEventTypeTooLong, DiagnosticSeverity.Error);
    }

    [Fact]
    public void Double_prefix_is_a_warning()
    {
        GeneratorRun run = GeneratorHarness.Run(Sources.WalletStream(
            KeepWithStreamType,
            depositType: "com.my-comp.wallet.deposit"));

        AssertSingleDiagnostic(run, EvDbErrorsNumbers.CloudEventDoublePrefix, DiagnosticSeverity.Warning);
        Assert.Empty(run.CompilationErrors);
    }

    [Theory]
    [InlineData("")]
    [InlineData(KeepWithStreamType)]
    public void Message_without_payload_attribute_reports_the_diagnostic_instead_of_crashing(string cloudEventAttribute)
    {
        string unnamedMessage = """
            namespace EvDb.GeneratorTests.Wallet;

            public partial record Withdraw(int Amount);
            """;
        string messages = Sources.WalletMessages().Replace("""
            [EvDbDefineMessagePayload("withdraw")]
            public partial record Withdraw(int Amount);
            """.Trim(), string.Empty);

        GeneratorRun run = GeneratorHarness.Run(
            Sources.WalletEvents, messages, unnamedMessage, Sources.WalletOutbox, Sources.WalletFactory(cloudEventAttribute));

        AssertSingleDiagnostic(run, EvDbErrorsNumbers.MissingViewName, DiagnosticSeverity.Error);
    }

    private static void AssertSingleDiagnostic(
        GeneratorRun run,
        EvDbErrorsNumbers expected,
        DiagnosticSeverity severity)
    {
        Assert.All(run.Result.Results, r => Assert.Null(r.Exception));
        Diagnostic diagnostic = Assert.Single(run.GeneratorDiagnostics);
        Assert.Equal($"EvDb{(int)expected:D4}", diagnostic.Id);
        Assert.Equal(severity, diagnostic.Severity);
    }

    #endregion // Diagnostics
}
