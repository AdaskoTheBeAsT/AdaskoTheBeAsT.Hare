using System;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>
/// The parts of a connection string such as <c>amqps://user:password@host:5671/vhost</c>. The schemes <c>amqp</c>,
/// <c>amqps</c>, <c>rabbitmq-stream</c> and <c>rabbitmq-stream+tls</c> are known.
/// </summary>
public sealed class ConnectionUri
{
    private ConnectionUri(
        HareEndpoint endpoint,
        bool useTls,
        string? userName,
        string? password,
        string virtualHost)
    {
        Endpoint = endpoint;
        UseTls = useTls;
        UserName = userName;
        Password = password;
        VirtualHost = virtualHost;
    }

    public HareEndpoint Endpoint { get; }

    public bool UseTls { get; }

    public string? UserName { get; }

    public string? Password { get; }

    /// <summary>Gets the virtual host, which is <c>/</c> when the URI names none.</summary>
    public string VirtualHost { get; }

    public static ConnectionUri Parse(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);

        // The value may hold a password, so no message repeats it.
        if (!Uri.TryCreate(value, UriKind.Absolute, out var uri)
            || string.IsNullOrEmpty(uri.Host))
        {
            throw new FormatException("The connection string is not an absolute URI with a host name.");
        }

        var (useTls, defaultPort) = uri.Scheme switch
        {
            "amqp" => (false, 5672),
            "amqps" => (true, 5671),
            "rabbitmq-stream" => (false, 5552),
            "rabbitmq-stream+tls" => (true, 5551),
            _ => throw new FormatException($"The connection string scheme '{uri.Scheme}' is not known."),
        };

        var path = uri.AbsolutePath.TrimStart('/');
        if (path.Contains('/', StringComparison.Ordinal))
        {
            throw new FormatException("A slash inside the virtual host name must be written as %2F.");
        }

        string? userName = null;
        string? password = null;
        if (uri.UserInfo.Length > 0)
        {
            var separator = uri.UserInfo.IndexOf(':', StringComparison.Ordinal);
            userName = Uri.UnescapeDataString(separator < 0 ? uri.UserInfo : uri.UserInfo[..separator]);
            password = separator < 0 ? string.Empty : Uri.UnescapeDataString(uri.UserInfo[(separator + 1)..]);
        }

        return new ConnectionUri(
            new HareEndpoint(uri.IdnHost, uri.IsDefaultPort || uri.Port < 0 ? defaultPort : uri.Port),
            useTls,
            userName,
            password,
            path.Length == 0 ? "/" : Uri.UnescapeDataString(path));
    }

    /// <summary>Returns the address without the credentials.</summary>
    public override string ToString() => $"{(UseTls ? "tls" : "tcp")}://{Endpoint}/{Uri.EscapeDataString(VirtualHost)}";
}
