namespace EvDb.Core;

public interface IEvDbOutboxSerializer
{
    /// <summary>Media type of the default (System.Text.Json) serialization.</summary>
    static string DefaultFormat { get; } = "application/json";

    /// <summary>
    /// Gets the media type of the serialized payload (e.g. <c>application/avro</c>).
    /// It is stored in <c>serialize_type</c> and can be used as the CloudEvents
    /// <c>datacontenttype</c> / Kafka <c>content-type</c>.
    /// <c>json</c> (any case) is also accepted and normalized to <c>application/json</c>.
    /// </summary>
    string SerializerType { get; }

    /// <summary>
    /// Serializes the message payload to a different format (Ex: avro, protobuf, etc)
    /// </summary>
    /// <param name="channel">Logical routing channel</param>
    /// <param name="shardName">Table name routing of the message</param>
    /// <param name="payload">Payload of the message</param>
    /// <returns></returns>
    bool ShouldSerialize<T>(EvDbChannelName channel, EvDbShardName shardName, T payload)
        where T : IEvDbPayload;

    /// <summary>
    /// Serializes the message payload to a different format (Ex: avro, protobuf, etc)
    /// </summary>
    /// <param name="channel">Logical routing channel</param>
    /// <param name="shardName">Table name routing of the message</param>
    /// <param name="payload">Payload of the message</param>
    /// <returns></returns>
    byte[] Serialize<T>(EvDbChannelName channel, EvDbShardName shardName, T payload)
        where T : IEvDbPayload;
}