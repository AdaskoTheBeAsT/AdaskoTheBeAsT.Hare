using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>A chunk to handle, or a change of the single active consumer to answer.</summary>
/// <param name="Link">The subscription that received it.</param>
/// <param name="Epoch">The epoch of the queue at that time.</param>
/// <param name="IsUpdate">Whether it is a change of the single active consumer.</param>
/// <param name="Frame">The frame with the chunk. Its block is retained.</param>
/// <param name="ChunkStart">The position of the chunk in the frame.</param>
/// <param name="CorrelationId">Identifies the change in the answer.</param>
/// <param name="IsActive">Whether the consumer becomes active.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct QueuedWork(
    SubscriptionLink Link,
    int Epoch,
    bool IsUpdate,
    ReceivedFrame Frame,
    int ChunkStart,
    uint CorrelationId,
    bool IsActive)
{
    public static QueuedWork Chunk(
        SubscriptionLink link,
        int epoch,
        ReceivedFrame frame,
        int chunkStart) =>
        new(link, epoch, IsUpdate: false, frame, chunkStart, CorrelationId: 0, IsActive: false);

    public static QueuedWork Update(
        SubscriptionLink link,
        int epoch,
        uint correlationId,
        bool isActive) =>
        new(link, epoch, IsUpdate: true, Frame: default, ChunkStart: 0, correlationId, isActive);
}
