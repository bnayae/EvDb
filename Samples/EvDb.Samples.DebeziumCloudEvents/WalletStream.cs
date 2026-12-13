// Ignore Spelling: Wallet

using EvDb.Core;

namespace EvDb.Samples.DebeziumCloudEvents;

// A stream whose outbox messages are CloudEvents: [EvDbCloudEvent] makes the generated
// outbox store the spec version and compose the type, e.g. com.my-comp.wallet.deposit.

[EvDbDefineEventPayload("deposited")]
public partial record WalletDeposited(int Amount);

[EvDbAttachEventType<WalletDeposited>]
public partial interface IWalletEvents
{
}

[EvDbDefineMessagePayload("deposit")]
[EvDbAttachChannel(WalletChannels.Accounting)]
public partial record Deposit(int Amount);

public abstract class WalletChannels
{
    public const string Accounting = "accounting";
}

[EvDbAttachMessageType<Deposit>]
[EvDbOutbox<WalletStreamFactory>]
public partial class WalletOutbox
{
    protected override void ProduceOutboxMessages(WalletDeposited payload,
                                                 IEvDbEventMeta meta,
                                                 EvDbWalletStreamViews views,
                                                 WalletOutboxContext outbox)
    {
        outbox.Append(new Deposit(payload.Amount));
    }
}

[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]
[EvDbStreamFactory<IWalletEvents, WalletOutbox>("wallet")]
public partial class WalletStreamFactory
{
}
