using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>Opens connections to a broker.</summary>
public interface ITransportFactory
{
    ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken);
}
