using System;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Receives the answers for one publisher id.</summary>
internal interface IPublisherSink : IConnectionEntity
{
    /// <summary>Reports stored messages.</summary>
    /// <param name="publishingIds">The ids as they are in the frame, eight big-endian bytes each.</param>
    void OnConfirmed(ReadOnlySpan<byte> publishingIds);

    void OnRejected(
        ulong publishingId,
        StreamResponseCode code);
}
