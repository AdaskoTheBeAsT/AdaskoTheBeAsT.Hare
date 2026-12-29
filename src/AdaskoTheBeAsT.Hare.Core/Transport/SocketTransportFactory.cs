using System;
using System.Diagnostics.CodeAnalysis;
using System.Net.Security;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>Opens TCP connections, with TLS when it is configured.</summary>
public sealed class SocketTransportFactory : ITransportFactory
{
    private readonly SocketTransportOptions _options;

    public SocketTransportFactory()
        : this(new SocketTransportOptions())
    {
    }

    public SocketTransportFactory(SocketTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
    }

    public async ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
        };
        SslStream? sslStream = null;
        try
        {
            SocketBuffers.Apply(socket, _options);

            await socket.ConnectAsync(endpoint.Host, endpoint.Port, cancellationToken).ConfigureAwait(false);
            if (_options.Tls is { } tls)
            {
                sslStream = CreateSslStream(socket);
                await sslStream
                    .AuthenticateAsClientAsync(tls.CreateAuthenticationOptions(endpoint.Host), cancellationToken)
                    .ConfigureAwait(false);
            }

            return new SocketTransport(socket, sslStream, endpoint);
        }
        catch
        {
            if (sslStream is not null)
            {
                await sslStream.DisposeAsync().ConfigureAwait(false);
            }

            socket.Dispose();
            throw;
        }
    }

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP004:Don't ignore created IDisposable",
        Justification = "The SslStream owns the network stream.")]
    private static SslStream CreateSslStream(Socket socket) =>
        new(new NetworkStream(socket, ownsSocket: false), leaveInnerStreamOpen: false);
}
