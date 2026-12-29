using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Where a stream lives. The addresses are those that the broker advertises.</summary>
internal sealed record StreamMetadata(
    StreamResponseCode Code,
    HareEndpoint? Leader,
    IReadOnlyList<HareEndpoint> Replicas);
