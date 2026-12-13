using System.Text.RegularExpressions;

namespace EvDb.Core;

/// <summary>
/// Helpers for the media type (RFC 6838) stored in the outbox <c>serialize_type</c> column.
/// The stored value can be copied as-is into a CloudEvents <c>datacontenttype</c>
/// or a Kafka <c>content-type</c> header.
/// </summary>
public static partial class EvDbMediaType
{
    /// <summary>The media type of the default (System.Text.Json) serialization.</summary>
    public const string Json = "application/json";

    // RFC 6838 restricted-name
    private const string RestrictedName = @"[A-Za-z0-9][A-Za-z0-9!#$&^_.+\-]{0,126}";

    [GeneratedRegex($@"^(?<type>{RestrictedName})/(?<subtype>{RestrictedName})(?<parameters>\s*;.*)?$", RegexOptions.Singleline)]
    private static partial Regex MediaTypePattern();

    /// <summary>
    /// Normalizes a serializer's declared type into a media type.
    /// Trims; maps <c>json</c> (any case) to <c>application/json</c>;
    /// lower-cases the type and subtype; keeps parameters verbatim.
    /// </summary>
    /// <param name="value">The declared serializer type.</param>
    /// <param name="serializerType">The serializer's CLR type, used in the error message.</param>
    /// <exception cref="ArgumentException">The value is not a valid media type.</exception>
    public static string Normalize(string value, Type? serializerType = null)
    {
        string trimmed = value?.Trim() ?? string.Empty;
        if (trimmed.Equals("json", StringComparison.OrdinalIgnoreCase))
            return Json;

        Match match = MediaTypePattern().Match(trimmed);
        if (!match.Success)
        {
            string owner = serializerType?.FullName ?? "(default)";
            throw new ArgumentException(
                $"The outbox serializer '{owner}' returned SerializerType '{value}', which is not a valid media type. " +
                "Use 'type/subtype' (e.g. 'application/json', 'application/avro') or 'json'.",
                nameof(serializerType));
        }

        return $"{match.Groups["type"].Value.ToLowerInvariant()}/{match.Groups["subtype"].Value.ToLowerInvariant()}{match.Groups["parameters"].Value}";
    }

    /// <summary>
    /// True for <c>application/json</c> or any <c>+json</c> structured-syntax subtype; parameters are ignored.
    /// </summary>
    public static bool IsJson(string mediaType)
    {
        if (string.IsNullOrWhiteSpace(mediaType))
            return false;
        int semi = mediaType.IndexOf(';');
        string essence = (semi < 0 ? mediaType : mediaType[..semi]).Trim();
        return essence.Equals(Json, StringComparison.OrdinalIgnoreCase) ||
               (essence.Contains('/') && essence.EndsWith("+json", StringComparison.OrdinalIgnoreCase));
    }
}
