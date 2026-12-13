using EvDb.SourceGenerator.Helpers;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using System.Text.RegularExpressions;

namespace EvDb.SourceGenerator;

/// <summary>
/// The <c>[EvDbCloudEvent]</c> attribute of a stream factory, validated,
/// with the CloudEvents type prefix computed from it.
/// </summary>
internal sealed class CloudEventInfo
{
    private const string CLOUD_EVENT_ATT = "EvDbCloudEventAttribute";
    private const string DEFAULT_SPEC_VERSION = "1.0";
    // Matches CloudEventDomainFormatter.Reverse and CloudEventTypeBehavior.None
    private const int DOMAIN_FORMAT_REVERSE = 1;
    private const int TYPE_BEHAVIOR_NONE = 1;

    /// <summary>
    /// The width of the <c>message_type</c> column.
    /// </summary>
    internal const int MAX_TYPE_LENGTH = 255;

    /// <summary>
    /// The message-type alphabet (see <c>EvDbMessageTypeName</c>).
    /// </summary>
    private static readonly Regex NAME_ALPHABET = new(@"^[a-zA-Z][a-zA-Z0-9_\.\-@#]*$", RegexOptions.Compiled);

    private CloudEventInfo(string typePrefix, string specVersion)
    {
        TypePrefix = typePrefix;
        SpecVersion = specVersion;
    }

    /// <summary>
    /// The CloudEvents type prefix, e.g. <c>com.my-comp.wallet</c>.
    /// </summary>
    public string TypePrefix { get; }

    /// <summary>
    /// The CloudEvents spec version, e.g. <c>1.0</c>.
    /// </summary>
    public string SpecVersion { get; }

    /// <summary>
    /// The message type stored for a message whose payload type is <paramref name="payloadType"/>.
    /// </summary>
    public string ToStoredType(string payloadType) => $"{TypePrefix}.{payloadType}";

    #region Create

    /// <summary>
    /// Reads <c>[EvDbCloudEvent]</c> from the stream factory and validates it,
    /// reporting each problem as a diagnostic.
    /// </summary>
    /// <param name="context">The generator context the diagnostics are reported to.</param>
    /// <param name="syntax">The outbox declaration the diagnostics point at.</param>
    /// <param name="factoryTypeSymbol">The stream factory.</param>
    /// <param name="messages">The messages attached to the outbox.</param>
    /// <returns>
    /// Null when the factory has no <c>[EvDbCloudEvent]</c> attribute, or when it has errors.
    /// </returns>
    public static CloudEventInfo? Create(
        SourceProductionContext context,
        TypeDeclarationSyntax syntax,
        ITypeSymbol factoryTypeSymbol,
        IEnumerable<OutboxTypeInfo> messages)
    {
        AttributeData? att = factoryTypeSymbol.GetAttributes()
                                .FirstOrDefault(a => a.AttributeClass?.Name == CLOUD_EVENT_ATT);
        if (att == null)
            return null;

        string factoryName = factoryTypeSymbol.Name;
        bool valid = true;

        #region Read the attribute

        var ctorArgs = att.ConstructorArguments;
        string domain = ctorArgs.Length > 0 ? ctorArgs[0].Value as string ?? string.Empty : string.Empty;
        bool reverse = ctorArgs.Length > 1 && ctorArgs[1].Value is int domainFormat && domainFormat == DOMAIN_FORMAT_REVERSE;

        bool withStreamType = true;
        string? specVersion = DEFAULT_SPEC_VERSION;
        foreach (var named in att.NamedArguments)
        {
            switch (named.Key)
            {
                case "TypeBehavior":
                    withStreamType = !(named.Value.Value is int typeBehavior && typeBehavior == TYPE_BEHAVIOR_NONE);
                    break;
                case "SpecVersion":
                    specVersion = named.Value.Value as string;
                    break;
            }
        }

        #endregion //  Read the attribute

        #region Validation

        string formattedDomain = reverse
            ? string.Join(".", domain.Split('.').Reverse())
            : domain;
        if (!IsValidName(domain) || !IsValidName(formattedDomain))
        {
            context.Throw(EvDbErrorsNumbers.InvalidCloudEventDomain,
                $"[EvDbCloudEvent] on {factoryName}: the domain \"{domain}\" must start with a letter, " +
                @"use only letters, digits and _.-@# (pattern ^[a-zA-Z][a-zA-Z0-9_\.\-@#]*$), " +
                "and have no doubled or trailing dot",
                syntax);
            valid = false;
        }

        if (string.IsNullOrWhiteSpace(specVersion))
        {
            context.Throw(EvDbErrorsNumbers.EmptyCloudEventSpecVersion,
                $"[EvDbCloudEvent] on {factoryName}: SpecVersion must not be empty",
                syntax);
            valid = false;
        }

        string prefix = formattedDomain;
        if (withStreamType)
        {
            string streamType = GetStreamType(factoryTypeSymbol);
            if (!IsValidName(streamType))
            {
                context.Throw(EvDbErrorsNumbers.StreamTypeNotValidInCloudEventType,
                    $"[EvDbCloudEvent] on {factoryName}: the stream type \"{streamType}\" can't be part of the CloudEvents type. " +
                    @"It must start with a letter and use only letters, digits and _.-@# (no ':' or '/'), " +
                    "with no doubled or trailing dot. Rename the stream type, or set TypeBehavior = CloudEventTypeBehavior.None",
                    syntax);
                valid = false;
            }
            prefix = $"{formattedDomain}.{streamType}";
        }

        if (!valid)
            return null;

        var info = new CloudEventInfo(prefix, specVersion!);

        foreach (OutboxTypeInfo message in messages)
        {
            // A message without [EvDbDefineMessagePayload] is already reported (MissingViewName); skip it.
            if (message.StorageName is null)
                continue;

            string storedType = info.ToStoredType(message.StorageName);
            if (storedType.Length > MAX_TYPE_LENGTH)
            {
                context.Throw(EvDbErrorsNumbers.CloudEventTypeTooLong,
                    $"[EvDbCloudEvent] on {factoryName}: the CloudEvents type of {message.TypeName} " +
                    $"is {storedType.Length} characters long, the maximum is {MAX_TYPE_LENGTH}: {storedType}",
                    syntax);
                valid = false;
            }

            if (message.StorageName.StartsWith($"{prefix}.", StringComparison.Ordinal))
            {
                context.Throw(EvDbErrorsNumbers.CloudEventDoublePrefix,
                    $"[EvDbCloudEvent] on {factoryName}: the message type \"{message.StorageName}\" of {message.TypeName} " +
                    $"already starts with the CloudEvents prefix \"{prefix}\", so it is stored as \"{storedType}\". " +
                    "Use the short name in [EvDbDefineMessagePayload]",
                    syntax,
                    DiagnosticSeverity.Warning);
            }
        }

        #endregion //  Validation

        return valid ? info : null;
    }

    #endregion //  Create

    #region IsValidName

    /// <summary>
    /// Whether <paramref name="name"/> fits the message-type alphabet,
    /// with no doubled or trailing dot.
    /// </summary>
    private static bool IsValidName(string name) =>
        NAME_ALPHABET.IsMatch(name)
        && name.IndexOf("..", StringComparison.Ordinal) < 0
        && !name.EndsWith(".", StringComparison.Ordinal);

    #endregion //  IsValidName

    #region GetStreamType

    private static string GetStreamType(ITypeSymbol factoryTypeSymbol)
    {
        AttributeData? attOfFactory = factoryTypeSymbol.GetAttributes()
                                .FirstOrDefault(a => a.AttributeClass?.Name == EvDbGenerator.STREAM_FACTORY_ATT);
        if (attOfFactory.TryGetValue("streamType", out string streamType))
            return streamType ?? string.Empty;
        return string.Empty;
    }

    #endregion //  GetStreamType
}
