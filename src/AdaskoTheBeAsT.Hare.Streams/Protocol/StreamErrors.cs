using System.Globalization;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Turns response codes into exceptions.</summary>
internal static class StreamErrors
{
    public static HareException Create(
        StreamResponseCode code,
        string operation)
    {
        var message = string.Create(
            CultureInfo.InvariantCulture,
            $"{operation} failed: {Describe(code)} (code {(int)code}).");
        return IsAuthenticationError(code)
            ? new AuthenticationFailedException(message)
            : new BrokerException(message)
            {
                Code = (int)code,
                Condition = code.ToString(),
                IsTransient = IsTransient(code),
            };
    }

    public static StreamPublishRejectedException CreateRejection(StreamResponseCode code) =>
        new(
            string.Create(
                CultureInfo.InvariantCulture,
                $"The broker rejected the message: {Describe(code)} (code {(int)code})."))
        {
            Code = code,
        };

    public static string Describe(StreamResponseCode code) =>
        code switch
        {
            StreamResponseCode.StreamDoesNotExist => "the stream does not exist",
            StreamResponseCode.SubscriptionIdAlreadyExists => "the subscription id already exists",
            StreamResponseCode.SubscriptionIdDoesNotExist => "the subscription id does not exist",
            StreamResponseCode.StreamAlreadyExists => "the stream already exists",
            StreamResponseCode.StreamNotAvailable => "the stream is not available",
            StreamResponseCode.SaslMechanismNotSupported => "the SASL mechanism is not supported",
            StreamResponseCode.AuthenticationFailure => "the credentials were refused",
            StreamResponseCode.SaslError => "SASL error",
            StreamResponseCode.SaslChallenge => "the SASL mechanism needs more than one step",
            StreamResponseCode.AuthenticationFailureLoopback => "this user can connect only from the broker host",
            StreamResponseCode.VirtualHostAccessFailure => "the virtual host cannot be accessed",
            StreamResponseCode.UnknownFrame => "unknown frame",
            StreamResponseCode.FrameTooLarge => "the frame is too large",
            StreamResponseCode.InternalError => "internal broker error",
            StreamResponseCode.AccessRefused => "access refused",
            StreamResponseCode.PreconditionFailed => "precondition failed",
            StreamResponseCode.PublisherDoesNotExist => "the publisher does not exist",
            StreamResponseCode.NoOffset => "no offset was found",
            StreamResponseCode.SaslCannotChangeMechanism => "the SASL mechanism cannot be changed",
            StreamResponseCode.SaslCannotChangeUserName => "the user name cannot be changed",
            _ => "unknown error",
        };

    private static bool IsAuthenticationError(StreamResponseCode code) =>
        code is StreamResponseCode.SaslMechanismNotSupported
            or StreamResponseCode.AuthenticationFailure
            or StreamResponseCode.SaslError
            or StreamResponseCode.SaslChallenge
            or StreamResponseCode.AuthenticationFailureLoopback
            or StreamResponseCode.SaslCannotChangeMechanism
            or StreamResponseCode.SaslCannotChangeUserName;

    private static bool IsTransient(StreamResponseCode code) =>
        code is StreamResponseCode.StreamNotAvailable
            or StreamResponseCode.InternalError
            or StreamResponseCode.SubscriptionIdAlreadyExists
            or StreamResponseCode.PublisherDoesNotExist;
}
