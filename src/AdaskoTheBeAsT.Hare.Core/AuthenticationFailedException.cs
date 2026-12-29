using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>The broker refused the credentials, or no SASL mechanism is shared with it.</summary>
public sealed class AuthenticationFailedException : HareException
{
    public AuthenticationFailedException()
        : base("Authentication failed.")
    {
    }

    public AuthenticationFailedException(string message)
        : base(message)
    {
    }

    public AuthenticationFailedException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }
}
