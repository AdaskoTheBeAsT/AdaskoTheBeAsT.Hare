using System;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>A request that waits for its response.</summary>
internal abstract class PendingRequest
{
    protected PendingRequest(ushort key)
    {
        Key = key;
    }

    public ushort Key { get; }

    /// <summary>Completes the request with a frame whose header was already read.</summary>
    public abstract void Complete(ref StreamFrameReader reader);

    public abstract void Fail(Exception error);
}
