namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>The command keys of the protocol reference. A response has the key of its request plus the top bit.</summary>
internal static class StreamCommandKey
{
    public const ushort DeclarePublisher = 0x01;
    public const ushort Publish = 0x02;
    public const ushort PublishConfirm = 0x03;
    public const ushort PublishError = 0x04;
    public const ushort QueryPublisherSequence = 0x05;
    public const ushort DeletePublisher = 0x06;
    public const ushort Subscribe = 0x07;
    public const ushort Deliver = 0x08;
    public const ushort Credit = 0x09;
    public const ushort StoreOffset = 0x0a;
    public const ushort QueryOffset = 0x0b;
    public const ushort Unsubscribe = 0x0c;
    public const ushort Create = 0x0d;
    public const ushort Delete = 0x0e;
    public const ushort Metadata = 0x0f;
    public const ushort MetadataUpdate = 0x10;
    public const ushort PeerProperties = 0x11;
    public const ushort SaslHandshake = 0x12;
    public const ushort SaslAuthenticate = 0x13;
    public const ushort Tune = 0x14;
    public const ushort Open = 0x15;
    public const ushort Close = 0x16;
    public const ushort Heartbeat = 0x17;
    public const ushort Route = 0x18;
    public const ushort Partitions = 0x19;
    public const ushort ConsumerUpdate = 0x1a;
    public const ushort ExchangeCommandVersions = 0x1b;
    public const ushort StreamStats = 0x1c;
    public const ushort CreateSuperStream = 0x1d;
    public const ushort DeleteSuperStream = 0x1e;
    public const ushort ResolveOffsetSpec = 0x1f;

    public const ushort ResponseFlag = 0x8000;

    public static string GetName(ushort key) =>
        (key & ~ResponseFlag) switch
        {
            DeclarePublisher => nameof(DeclarePublisher),
            QueryPublisherSequence => nameof(QueryPublisherSequence),
            DeletePublisher => nameof(DeletePublisher),
            Subscribe => nameof(Subscribe),
            QueryOffset => nameof(QueryOffset),
            Unsubscribe => nameof(Unsubscribe),
            Create => nameof(Create),
            Delete => nameof(Delete),
            Metadata => nameof(Metadata),
            PeerProperties => nameof(PeerProperties),
            SaslHandshake => nameof(SaslHandshake),
            SaslAuthenticate => nameof(SaslAuthenticate),
            Tune => nameof(Tune),
            Open => nameof(Open),
            Close => nameof(Close),
            Route => nameof(Route),
            Partitions => nameof(Partitions),
            ExchangeCommandVersions => nameof(ExchangeCommandVersions),
            StreamStats => nameof(StreamStats),
            CreateSuperStream => nameof(CreateSuperStream),
            DeleteSuperStream => nameof(DeleteSuperStream),
            ResolveOffsetSpec => nameof(ResolveOffsetSpec),
            _ => $"0x{key:x4}",
        };
}
