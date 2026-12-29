//HintName: EvDb.GeneratorTests.Wallet/WalletOutboxBase.g.cs
#nullable enable
#pragma warning disable CS8625 // Cannot convert null literal to non-nullable reference type.
#pragma warning disable CS0105 // Using directive appeared previously in this namespace
#pragma warning disable CS0108 // hides inherited member.

using System.Collections.Immutable;
using System.Text.Json;
// ####################  GENERATED AT: {scrubbed} ####################
using EvDb.Core;
namespace EvDb.GeneratorTests.Wallet;
using EvDb.Core.Internals;
using Microsoft.Extensions.Logging;
using EvDb.GeneratorTests.Wallet;

// ReSharper disable once UnusedType.Global

[System.CodeDom.Compiler.GeneratedCode("EvDb.SourceGenerator","{version}")]
[global::System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]

public abstract class WalletOutboxBase : IEvDbOutboxProducer 
{
    public static readonly EvDbShardName DEFAULT_SHARD_NAME = "outbox";
    /// <summary>
    /// All the shards (tables/collections) of the outbox: the default shard and every shard of the outbox shards, without duplicates.
    /// </summary>
    public static readonly IImmutableList<EvDbShardName> ALL_SHARDS =
            ImmutableList.CreateRange(
                new EvDbShardName[]
                {
                    DEFAULT_SHARD_NAME,
                    WalletShards.Deposits,
                    WalletShards.Withdrawals
                }.Distinct());

    private readonly EvDbWalletStream _evDbStream;
    private readonly ILogger _logger;
    private readonly JsonSerializerOptions? _serializationOptions;

    public WalletOutboxBase(ILogger logger, EvDbWalletStream evDbStream)
    {
        _evDbStream = evDbStream;
        _serializationOptions = _evDbStream.Options;
        _logger = logger;
    }



    void IEvDbOutboxProducer.OnProduceOutboxMessages(
        EvDbEvent e,
        IImmutableList<IEvDbViewStore> views)
    {
        EvDbWalletStreamViews states = _evDbStream.Views;
        WalletOutboxContext outbox = new(_logger, _evDbStream, e);
        IEvDbEventConverter c = e;
        switch (e.EventType)
        {

            case "deposited":
                {
                    var payload = c.GetData<EvDb.GeneratorTests.Wallet.Deposited>(_serializationOptions);
                    ProduceOutboxMessages(payload, e, states, outbox);
                    break;
                }
            
        }
    }

    protected virtual void ProduceOutboxMessages(
        EvDb.GeneratorTests.Wallet.Deposited payload,
        IEvDbEventMeta meta,
        EvDbWalletStreamViews views,
        WalletOutboxContext outbox)
    {
    }


    private IEnumerable<EvDbShardName> ToShardsName(Shards[] options) => options.Select(info => ToShardName(info));

    private EvDbShardName ToShardName(Shards option)
    {
        string table = option switch
        {

            Shards.Deposits => (string)WalletShards.Deposits,
            Shards.Withdrawals => (string)WalletShards.Withdrawals,
            _ => throw new NotSupportedException(),
        };
        return table;
    }


    public enum Shards
    {

        Deposits   ,
        Withdrawals   
    }
}
