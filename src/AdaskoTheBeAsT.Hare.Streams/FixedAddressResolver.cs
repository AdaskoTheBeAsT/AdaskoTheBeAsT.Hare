using System;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Uses one address for every node, for example the mapped port of a container with a single broker.</summary>
public sealed class FixedAddressResolver : IStreamAddressResolver
{
    private readonly HareEndpoint _endpoint;

    public FixedAddressResolver(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        _endpoint = endpoint;
    }

    public HareEndpoint Resolve(HareEndpoint advertised) => _endpoint;
}
