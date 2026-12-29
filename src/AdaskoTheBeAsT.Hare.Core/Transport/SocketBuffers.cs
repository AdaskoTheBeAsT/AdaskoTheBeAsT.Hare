using System;
using System.Net.Sockets;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>Chooses the buffer sizes of a socket.</summary>
internal static class SocketBuffers
{
    /// <summary>
    /// The write loop sends up to a megabyte in one call. With the default of Windows, 64 KiB, such a call waits until
    /// the peer took nearly everything, so the connection idles between two calls. The receive buffer decides how much
    /// the peer can send ahead while the read loop is busy.
    /// </summary>
    public const int WindowsBufferSize = 1024 * 1024;

    /// <summary>Sets the sizes. The socket must not be connected yet.</summary>
    public static void Apply(
        Socket socket,
        SocketTransportOptions options)
    {
        var isWindows = OperatingSystem.IsWindows();
        if (GetSize(options.SendBufferSize, isWindows) is { } sendBufferSize)
        {
            socket.SendBufferSize = sendBufferSize;
        }

        if (GetSize(options.ReceiveBufferSize, isWindows) is { } receiveBufferSize)
        {
            socket.ReceiveBufferSize = receiveBufferSize;
        }
    }

    /// <summary>
    /// Linux and macOS grow the buffers when it helps, and a fixed size switches that off, so they get none by default.
    /// </summary>
    public static int? GetSize(
        int? configured,
        bool isWindows) =>
        configured ?? (isWindows ? WindowsBufferSize : null);
}
