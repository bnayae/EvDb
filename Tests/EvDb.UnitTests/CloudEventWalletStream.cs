using EvDb.Core;

namespace EvDb.UnitTests.CloudEvents;

// A real [EvDbCloudEvent] stream, so the tests run against generated code.

[EvDbDefineEventPayload("deposited")]
public partial record WalletDeposited(int Amount);

[EvDbAttachEventType<WalletDeposited>]
public partial interface IWalletEvents
{
}

[EvDbDefineMessagePayload("deposit")]
public partial record Deposit(int Amount);

[EvDbAttachMessageType<Deposit>]
[EvDbOutbox<WalletStreamFactory>]
public partial class WalletOutbox
{
}

[EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse)]
[EvDbStreamFactory<IWalletEvents, WalletOutbox>("wallet")]
public partial class WalletStreamFactory
{
}
