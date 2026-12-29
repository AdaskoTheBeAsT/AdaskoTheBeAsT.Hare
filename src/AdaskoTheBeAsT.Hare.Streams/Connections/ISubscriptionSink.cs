using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Receives the deliveries for one subscription id.</summary>
internal interface ISubscriptionSink : IConnectionEntity
{
    /// <summary>Takes a chunk. The sink retains the block when it needs the data after this call.</summary>
    /// <param name="frame">The frame that holds the chunk.</param>
    /// <param name="chunkStart">The position of the chunk in the frame.</param>
    void OnChunk(
        ReceivedFrame frame,
        int chunkStart);

    /// <summary>The broker made this single active consumer active or inactive and waits for an answer.</summary>
    void OnConsumerUpdate(
        uint correlationId,
        bool isActive);
}
