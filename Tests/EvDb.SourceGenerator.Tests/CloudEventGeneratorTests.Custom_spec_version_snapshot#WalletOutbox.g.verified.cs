//HintName: EvDb.GeneratorTests.Wallet/WalletOutbox.g.cs
#nullable enable
#pragma warning disable CS8625 // Cannot convert null literal to non-nullable reference type.
#pragma warning disable CS0105 // Using directive appeared previously in this namespace
#pragma warning disable CS0108 // hides inherited member.

using System.Collections.Immutable;
using System.Text.Json;
// ####################  GENERATED AT: {scrubbed} ####################
using EvDb.Core;
namespace EvDb.GeneratorTests.Wallet;
using Microsoft.Extensions.Logging;

// ReSharper disable once UnusedType.Global

[System.CodeDom.Compiler.GeneratedCode("EvDb.SourceGenerator","{version}")]
[global::System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]

partial class WalletOutbox : WalletOutboxBase
{
    public WalletOutbox(ILogger logger, EvDbWalletStream evDbStream): base(logger, evDbStream)
    {
    }

    /// <summary>
    /// The message type each attached message is stored with,
    /// e.g. for filtering with <c>EvDbMessageFilter.AddMessageType</c>.
    /// </summary>
    public static class MessageTypes
    {
        public const string Deposit = "com.my-comp.wallet.deposit";
        public const string Withdraw = "com.my-comp.wallet.withdraw";
    }
}
