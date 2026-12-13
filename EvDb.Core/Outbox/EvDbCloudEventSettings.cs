namespace EvDb.Core;

/// <summary>
/// CloudEvents settings of an outbox context.
/// When present, the stored <c>message_type</c> is the full CloudEvents type
/// (<c>{TypePrefix}.{PayloadType}</c>) and <c>spec_version</c> holds <see cref="SpecVersion"/>.
/// </summary>
/// <param name="TypePrefix">The prefix of the CloudEvents type, e.g. <c>com.my-comp.wallet</c>.</param>
/// <param name="SpecVersion">The CloudEvents spec version, e.g. <c>1.0</c>.</param>
public readonly record struct EvDbCloudEventSettings(string TypePrefix, string SpecVersion);
