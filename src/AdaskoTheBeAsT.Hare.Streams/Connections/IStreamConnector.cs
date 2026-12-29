using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Opens connections that are ready to use.</summary>
internal interface IStreamConnector
{
    Task<StreamConnection> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken);

    /// <summary>Connects to the first configured broker that works.</summary>
    Task<StreamConnection> ConnectAnyAsync(CancellationToken cancellationToken);
}
