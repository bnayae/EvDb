namespace EvDb.Core;

/// <summary>
/// How the CloudEvents domain is turned into the start of the type.
/// </summary>
public enum CloudEventDomainFormatter
{
    /// <summary>
    /// The domain is used as written, e.g. <c>com.my-comp</c>.
    /// </summary>
    Keep,
    /// <summary>
    /// The dot-separated segments are reversed, e.g. <c>my-comp.com</c> becomes <c>com.my-comp</c>.
    /// </summary>
    Reverse
}

/// <summary>
/// What goes between the domain and the message type in the CloudEvents type.
/// </summary>
public enum CloudEventTypeBehavior
{
    /// <summary>
    /// The type is <c>{domain}.{streamType}.{messageType}</c>.
    /// </summary>
    WithStreamType,
    /// <summary>
    /// The type is <c>{domain}.{messageType}</c>.
    /// </summary>
    None
}

/// <summary>
/// Marks a stream factory as a CloudEvents stream.
/// The outbox messages of the stream are stored with the full CloudEvents type
/// (<c>{domain}[.{streamType}].{messageType}</c>) and the CloudEvents spec version.
/// The source generator validates the attribute at compile time.
/// </summary>
/// <example>
/// <code>
/// [EvDbCloudEvent("my-comp.com", CloudEventDomainFormatter.Reverse, TypeBehavior = CloudEventTypeBehavior.None, SpecVersion = "1.0")]
/// </code>
/// </example>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = false, Inherited = false)]
public sealed class EvDbCloudEventAttribute : Attribute
{
    /// <summary>
    /// Initializes a new instance of the <see cref="EvDbCloudEventAttribute"/> class.
    /// </summary>
    /// <param name="domain">The domain the CloudEvents type starts with, e.g. <c>com.my-comp</c>.</param>
    /// <param name="domainFormat">How the domain is formatted.</param>
    public EvDbCloudEventAttribute(string domain,
                                   CloudEventDomainFormatter domainFormat = CloudEventDomainFormatter.Keep)
    {
        Domain = domain;
        DomainFormat = domainFormat;
    }

    /// <summary>
    /// The domain the CloudEvents type starts with.
    /// </summary>
    public string Domain { get; }

    /// <summary>
    /// How the domain is formatted.
    /// </summary>
    public CloudEventDomainFormatter DomainFormat { get; }

    /// <summary>
    /// Whether the stream type is part of the CloudEvents type.
    /// </summary>
    public CloudEventTypeBehavior TypeBehavior { get; init; } = CloudEventTypeBehavior.WithStreamType;

    /// <summary>
    /// The CloudEvents spec version.
    /// </summary>
    public string SpecVersion { get; init; } = "1.0";
}
