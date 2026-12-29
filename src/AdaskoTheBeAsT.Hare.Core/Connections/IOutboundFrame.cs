using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>Something that encodes itself into the output buffer. Usually a <see langword="ref struct"/>.</summary>
public interface IOutboundFrame
{
    /// <summary>
    /// Appends one or more complete frames. It runs under the output lock, so it must be short and must not wait.
    /// If it throws, everything it wrote is dropped.
    /// </summary>
    void Write(PooledBufferWriter writer);
}
