using System;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>SASL PLAIN (RFC 4616). It sends the password, so use it with TLS outside trusted networks.</summary>
public sealed class PlainSaslMechanism : ISaslMechanism
{
    public string Name => "PLAIN";

    public byte[] CreateInitialResponse(HareCredentials credentials)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        var userLength = Encoding.UTF8.GetByteCount(credentials.UserName);
        var response = new byte[2 + userLength + Encoding.UTF8.GetByteCount(credentials.Password)];
        Encoding.UTF8.GetBytes(credentials.UserName, response.AsSpan(1));
        Encoding.UTF8.GetBytes(credentials.Password, response.AsSpan(2 + userLength));
        return response;
    }
}
