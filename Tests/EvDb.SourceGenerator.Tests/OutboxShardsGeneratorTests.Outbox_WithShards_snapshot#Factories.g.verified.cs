//HintName: EvDb.GeneratorTests.Wallet/WalletStreamFactory/Factories.g.cs
#nullable enable
#pragma warning disable CS8625 // Cannot convert null literal to non-nullable reference type.
#pragma warning disable CS0105 // Using directive appeared previously in this namespace
#pragma warning disable CS0108 // hides inherited member.

using System.Collections.Immutable;
using System.Text.Json;
// ####################  GENERATED AT: {scrubbed} ####################
using EvDb.Core;
namespace EvDb.GeneratorTests.Wallet;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

// ReSharper disable once UnusedType.Global

[System.CodeDom.Compiler.GeneratedCode("EvDb.SourceGenerator","{version}")]
[global::System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]

partial class WalletStreamFactory: EvDbStreamFactoryBase<IEvDbWalletStream>,
        IEvDbWalletStreamFactory
{
    #region Ctor
    
    public WalletStreamFactory(
            [FromKeyedServices("wallet")]IEvDbStorageStreamAdapter storageAdapter,                    
       
            ILogger<EvDbWalletStream> logger,
            TimeProvider? timeProvider = null,
            IEvDbEventHeadersProvider? headersProvider = null) : base(logger, storageAdapter, timeProvider, headersProvider)
    {
        ViewFactories = new IEvDbViewFactory[] 
        {       
        };
    }
    
    #endregion // Ctor
                                         
    protected override IEvDbViewFactory[] ViewFactories { get; }

    #region StreamType

    public override EvDbStreamTypeName StreamType { get; } =  "wallet";

    #endregion // StreamType

    #region OnCreate

    protected override EvDbWalletStream OnCreate(
            string streamId,
            IImmutableList<IEvDbViewStore> views,
            long lastStoredEventOffset)
    {
        EvDbWalletStream stream =
            new(
                _logger,
                this,
                views,
                _storageAdapter,
                streamId,
                lastStoredEventOffset);

        return stream;
    }

    #endregion // OnCreate                    

    #region OutboxShards

    protected override IImmutableList<EvDbShardName> OutboxShards => EvDb.GeneratorTests.Wallet.WalletOutbox.ALL_SHARDS;

    #endregion // OutboxShards

    #region GetTimeTravelAsync

    async IAsyncEnumerable<EvDbTimeTravelStep<EvDbWalletStreamViews>> IEvDbWalletStreamFactory.GetTimeTravelAsync<TId>(
            TId streamId,
            long startingOffset,
            EvDbTimeTravelOptions? options,
            [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            yield break;

        IAsyncEnumerable<EvDbTimeTravelStep<IImmutableList<IEvDbViewStore>>> steps =
            GetTimeTravelCoreAsync(
                    streamId.ToString()!,
                    startingOffset,
                    options ?? EvDbTimeTravelOptions.Default,
                    cancellationToken);

        EvDbWalletStreamViews? views = null;
        await foreach (EvDbTimeTravelStep<IImmutableList<IEvDbViewStore>> step in steps)
        {
            views ??= new EvDbWalletStreamViews(step.Views);
            yield return new EvDbTimeTravelStep<EvDbWalletStreamViews>(step.Event, views, step.Messages);
        }
    }

    #endregion // GetTimeTravelAsync
}
