using System;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>A user name with its password or access token.</summary>
public sealed class HareCredentials
{
    public HareCredentials(
        string userName,
        string password,
        DateTimeOffset? expiresAt = null)
    {
        ArgumentNullException.ThrowIfNull(userName);
        ArgumentNullException.ThrowIfNull(password);
        UserName = userName;
        Password = password;
        ExpiresAt = expiresAt;
    }

    public string UserName { get; }

    /// <summary>Gets the password, or the access token when OAuth 2 is used.</summary>
    public string Password { get; }

    /// <summary>Gets the time at which the secret stops working, if it does.</summary>
    public DateTimeOffset? ExpiresAt { get; }

    /// <summary>Returns the user name only, so the secret cannot reach a log by accident.</summary>
    public override string ToString() => UserName;
}
