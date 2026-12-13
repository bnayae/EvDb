// Ignore Spelling: Wallet

using EvDb.Core;

namespace EvDb.IntegrationTests.CloudEvents;

// A real [EvDbCloudEvent] stream, shared by the CloudEvents integration tests.

[EvDbDefineEventPayload("deposited")]
public partial record WalletDeposited(int Amount);

[EvDbAttachEventType<WalletDeposited>]
public partial interface IWalletEvents
{
}

[EvDbDefineMessagePayload("deposit")]
[EvDbAttachChannel(WalletChannels.Accounting)]
[EvDbAttachChannel(WalletChannels.Notifications)]
public partial record Deposit(int Amount);

public abstract class WalletChannels
{
    public const string Accounting = "accounting";
    public const string Notifications = "notifications";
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
        var deposit = new Deposit(payload.Amount);
        outbox.Append(deposit, DepositChannels.Accounting);
        outbox.Append(deposit, DepositChannels.Notifications);
    }
}

[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]
[EvDbStreamFactory<IWalletEvents, WalletOutbox>("wallet")]
public partial class WalletStreamFactory
{
}
