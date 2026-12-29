using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>Interprets the frames of one <see cref="FrameConnection"/>.</summary>
public interface IFrameProtocol
{
    /// <summary>Gets the number of bytes that are needed to know how long a frame is.</summary>
    int HeaderSize { get; }

    /// <summary>
    /// Returns the length of the whole frame, header included. The connection checks it against the maximum.
    /// </summary>
    long GetFrameLength(ReadOnlySpan<byte> header);

    /// <summary>
    /// Handles one frame. The next frame is read only after the returned task finished, which is how a protocol
    /// slows the broker down. An exception closes the connection.
    /// </summary>
    ValueTask OnFrameAsync(ReceivedFrame frame);

    /// <summary>Queues a heartbeat frame.</summary>
    void WriteHeartbeat();

    /// <summary>
    /// Called exactly once when the connection stops being usable. It fails everything that is pending. It can run
    /// at the same time as <see cref="OnFrameAsync"/>, must not block, and must release a paused reader.
    /// </summary>
    void OnTerminated(HareException reason);
}
