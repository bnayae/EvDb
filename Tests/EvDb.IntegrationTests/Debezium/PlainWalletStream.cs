// Ignore Spelling: Wallet

using EvDb.Core;

namespace EvDb.IntegrationTests.Debezium;

// The same deposit flow as the CloudEvents wallet, without [EvDbCloudEvent]:
// message_type stays the short name and spec_version stays NULL.

[EvDbDefineEventPayload("plain-deposited")]
public partial record PlainWalletDeposited(int Amount);

[EvDbAttachEventType<PlainWalletDeposited>]
public partial interface IPlainWalletEvents
{
}

[EvDbDefineMessagePayload("deposit")]
[EvDbAttachChannel(PlainWalletChannels.Accounting)]
public partial record PlainDeposit(int Amount);

public abstract class PlainWalletChannels
{
    public const string Accounting = "plain-accounting";
}

[EvDbAttachMessageType<PlainDeposit>]
[EvDbOutbox<PlainWalletStreamFactory>]
public partial class PlainWalletOutbox
{
    protected override void ProduceOutboxMessages(PlainWalletDeposited payload,
                                                 IEvDbEventMeta meta,
                                                 EvDbPlainWalletStreamViews views,
                                                 PlainWalletOutboxContext outbox)
    {
        outbox.Append(new PlainDeposit(payload.Amount));
    }
}

[EvDbStreamFactory<IPlainWalletEvents, PlainWalletOutbox>("plain-wallet")]
public partial class PlainWalletStreamFactory
{
}
