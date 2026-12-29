using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>A connected byte stream. One read and one write may run at the same time.</summary>
/// <remarks>
/// Reads and writes take no cancellation token. <see cref="Abort"/> is the only way to end them early, because a
/// partly written frame leaves the connection unusable anyway.
/// </remarks>
public interface ITransport : IAsyncDisposable
{
    HareEndpoint RemoteEndpoint { get; }

    /// <summary>Reads some bytes. Zero means that the peer closed the stream.</summary>
    ValueTask<int> ReadAsync(Memory<byte> buffer);

    /// <summary>Writes some bytes and returns how many. The caller repeats the call for the rest.</summary>
    ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer);

    /// <summary>
    /// Closes the stream at once and makes pending reads and writes finish. Safe to call at any time, from any
    /// thread, and more than once. Must not block.
    /// </summary>
    void Abort();
}
