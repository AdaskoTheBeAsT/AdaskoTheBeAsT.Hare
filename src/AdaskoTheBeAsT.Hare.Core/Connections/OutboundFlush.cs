using System;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>
/// Records what <see cref="FrameConnection.FlushOutput"/> needs to do after one or more frames were queued while the
/// caller held another lock.
/// </summary>
public readonly record struct OutboundFlush(
    bool ShouldSignal,
    int QueuedBytes)
{
    /// <summary>Gets a value indicating whether any queued output still needs to be woken or flushed.</summary>
    public bool IsPending => ShouldSignal || QueuedBytes > 0;

    /// <summary>Combines two queued writes made before the same <see cref="FrameConnection.FlushOutput"/> call.</summary>
    public OutboundFlush Combine(OutboundFlush next) =>
        new(ShouldSignal || next.ShouldSignal, Math.Max(QueuedBytes, next.QueuedBytes));
}
