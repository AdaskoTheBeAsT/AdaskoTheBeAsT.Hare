using System;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>A TCP connection. Without TLS it uses the socket directly, which avoids the stream layer.</summary>
internal sealed class SocketTransport : ITransport
{
    private readonly Socket _socket;
    private readonly SslStream? _sslStream;

    public SocketTransport(
        Socket socket,
        SslStream? sslStream,
        HareEndpoint remoteEndpoint)
    {
        _socket = socket;
        _sslStream = sslStream;
        RemoteEndpoint = remoteEndpoint;
    }

    public HareEndpoint RemoteEndpoint { get; }

    public ValueTask<int> ReadAsync(Memory<byte> buffer) =>
        _sslStream is null
            ? _socket.ReceiveAsync(buffer, SocketFlags.None)
            : _sslStream.ReadAsync(buffer);

    public ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer) =>
        _sslStream is null
            ? _socket.SendAsync(buffer, SocketFlags.None)
            : WriteEncryptedAsync(_sslStream, buffer);

    public void Abort() => _socket.Dispose();

    public async ValueTask DisposeAsync()
    {
        _socket.Dispose();
        if (_sslStream is not null)
        {
            await _sslStream.DisposeAsync().ConfigureAwait(false);
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<int> WriteEncryptedAsync(
        SslStream sslStream,
        ReadOnlyMemory<byte> buffer)
    {
        await sslStream.WriteAsync(buffer).ConfigureAwait(false);
        return buffer.Length;
    }
}
