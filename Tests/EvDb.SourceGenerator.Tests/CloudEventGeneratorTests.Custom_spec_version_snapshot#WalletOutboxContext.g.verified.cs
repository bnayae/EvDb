//HintName: EvDb.GeneratorTests.Wallet/WalletOutboxContext.g.cs
#nullable enable
#pragma warning disable CS8625 // Cannot convert null literal to non-nullable reference type.
#pragma warning disable CS0105 // Using directive appeared previously in this namespace
#pragma warning disable CS0108 // hides inherited member.

using System.Collections.Immutable;
using System.Text.Json;
// ####################  GENERATED AT: {scrubbed} ####################
using EvDb.Core;
namespace EvDb.GeneratorTests.Wallet;
using EvDb.Core;
using EvDb.Core.Internals;
using Microsoft.Extensions.Logging;

// ReSharper disable once UnusedType.Global

[System.CodeDom.Compiler.GeneratedCode("EvDb.SourceGenerator","{version}")]
[global::System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]

public sealed class WalletOutboxContext : EvDbOutboxContextBase
{
    private static readonly EvDbShardName DEFAULT_SHARD_NAME = "outbox";
    protected override IImmutableList<IEvDbOutboxSerializer> OutboxSerializers { get; } = 
                                ImmutableArray<IEvDbOutboxSerializer>.Empty.AddRange(
                                                    (IEnumerable<IEvDbOutboxSerializer>)
                                                    []);
    protected override EvDbCloudEventSettings? CloudEventSettings { get; } = new("com.my-comp.wallet", "1.1");

    public WalletOutboxContext(
        ILogger logger, 
        EvDbStream evDbStream,
        IEvDbEventMeta relatedEventMeta)
                : base(logger, EvDbMessageSerializationMode.Strict, evDbStream, relatedEventMeta)
    {
    }

    public void Append(EvDb.GeneratorTests.Wallet.Deposit payload)
    {
        IEvDbOutboxProducerGeneric self = this;
        self.Append(payload, EvDbOutboxConstants.DEFAULT_OUTBOX, DEFAULT_SHARD_NAME); 
    }            

    public void Append(EvDb.GeneratorTests.Wallet.Withdraw payload)
    {
        IEvDbOutboxProducerGeneric self = this;
        self.Append(payload, EvDbOutboxConstants.DEFAULT_OUTBOX, DEFAULT_SHARD_NAME); 
    }            



}
