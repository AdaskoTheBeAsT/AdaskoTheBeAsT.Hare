using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>A frame whose content can be added to an unsent frame of the same source.</summary>
public interface ICoalescingFrame : IOutboundFrame
{
    /// <summary>Gets the object that identifies the source, compared by reference.</summary>
    object Source { get; }

    /// <summary>
    /// Adds the content to the frame that starts at <paramref name="frameStart"/>, which is the last one in the
    /// buffer. The header is patched after the content was written.
    /// </summary>
    /// <returns><see langword="false"/>, without a change, when the content needs a frame of its own.</returns>
    bool TryAppend(
        PooledBufferWriter writer,
        int frameStart);
}
