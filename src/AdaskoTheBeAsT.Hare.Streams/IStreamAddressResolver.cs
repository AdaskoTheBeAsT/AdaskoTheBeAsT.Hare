using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Maps the address that a broker node advertises to one that this client can reach. Containers, port mappings and
/// proxies need it.
/// </summary>
public interface IStreamAddressResolver
{
    HareEndpoint Resolve(HareEndpoint advertised);
}
