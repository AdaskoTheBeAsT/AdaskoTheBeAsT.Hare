using System;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>The reply codes that the client has to understand.</summary>
internal static class ReplyCodes
{
    public const ushort Success = 200;
    public const ushort ConnectionForced = 320;
    public const ushort AccessRefused = 403;
    public const ushort NotFound = 404;
    public const ushort ResourceLocked = 405;
    public const ushort ResourceError = 506;
    public const ushort NotAllowed = 530;
    public const ushort InternalError = 541;

    /// <summary>Tells whether the same request can succeed later without a change by an administrator.</summary>
    public static bool IsTransient(
        ushort code,
        string text) =>
        code switch
        {
            ConnectionForced or ResourceLocked or ResourceError or InternalError => true,

            // The broker reports two different things with one code. Only the text tells a queue in exclusive use from
            // a missing permission, and a full connection limit from a missing virtual host.
            AccessRefused => text.Contains("exclusive use", StringComparison.Ordinal),
            NotAllowed => text.Contains("limit", StringComparison.Ordinal),
            _ => false,
        };
}
