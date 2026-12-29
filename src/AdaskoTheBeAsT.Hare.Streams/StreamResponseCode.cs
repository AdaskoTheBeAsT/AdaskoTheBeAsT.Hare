namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>The response codes of the Streams protocol. <see cref="Core.BrokerException.Code"/> holds one of them.</summary>
public enum StreamResponseCode
{
    None = 0,
    Ok = 1,
    StreamDoesNotExist = 2,
    SubscriptionIdAlreadyExists = 3,
    SubscriptionIdDoesNotExist = 4,
    StreamAlreadyExists = 5,
    StreamNotAvailable = 6,
    SaslMechanismNotSupported = 7,
    AuthenticationFailure = 8,
    SaslError = 9,
    SaslChallenge = 10,
    AuthenticationFailureLoopback = 11,
    VirtualHostAccessFailure = 12,
    UnknownFrame = 13,
    FrameTooLarge = 14,
    InternalError = 15,
    AccessRefused = 16,
    PreconditionFailed = 17,
    PublisherDoesNotExist = 18,
    NoOffset = 19,
    SaslCannotChangeMechanism = 20,
    SaslCannotChangeUserName = 21,
}
