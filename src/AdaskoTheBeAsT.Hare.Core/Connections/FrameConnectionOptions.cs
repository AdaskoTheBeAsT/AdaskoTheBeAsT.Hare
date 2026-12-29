using System;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>Buffer sizes of a <see cref="FrameConnection"/>.</summary>
public sealed class FrameConnectionOptions
{
    /// <summary>Gets the size of the receive buffer. Larger frames get a larger buffer when they arrive.</summary>
    public int ReceiveBufferSize { get; init; } = 64 * 1024;

    /// <summary>Gets the number of queued output bytes from which publishers have to wait.</summary>
    public int OutputHighWaterMark { get; init; } = 1024 * 1024;

    /// <summary>Gets the largest accepted frame until the protocol negotiates another value.</summary>
    public int MaxFrameLength { get; init; } = 64 * 1024;

    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(ReceiveBufferSize, 4096);
        ArgumentOutOfRangeException.ThrowIfLessThan(OutputHighWaterMark, 4096);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxFrameLength, 512);
    }
}
