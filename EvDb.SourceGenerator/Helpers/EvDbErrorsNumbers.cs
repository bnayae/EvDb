namespace EvDb.SourceGenerator.Helpers;

public enum EvDbErrorsNumbers
{
    /// <summary>
    /// The partial class is missing
    /// </summary>
    MissingPartialClass = 13,
    /// <summary>
    /// The events set not match
    /// </summary>
    EventsNotMatch = 14,
    /// <summary>
    /// The missing view name
    /// </summary>
    MissingViewName = 15,
    /// <summary>
    /// The factory type not found
    /// </summary>
    FactoryTypeNotFound = 16,
    /// <summary>
    /// The no tables defined
    /// </summary>
    NoTablesDefined = 17,
    /// <summary>
    /// The domain of [EvDbCloudEvent] doesn't fit the message-type alphabet
    /// </summary>
    InvalidCloudEventDomain = 18,
    /// <summary>
    /// The spec version of [EvDbCloudEvent] is empty
    /// </summary>
    EmptyCloudEventSpecVersion = 19,
    /// <summary>
    /// The stream type is part of the CloudEvents type but doesn't fit the message-type alphabet
    /// </summary>
    StreamTypeNotValidInCloudEventType = 20,
    /// <summary>
    /// The CloudEvents type of a message is longer than 255 characters
    /// </summary>
    CloudEventTypeTooLong = 21,
    /// <summary>
    /// A message type already starts with the CloudEvents prefix (warning)
    /// </summary>
    CloudEventDoublePrefix = 22,
}
