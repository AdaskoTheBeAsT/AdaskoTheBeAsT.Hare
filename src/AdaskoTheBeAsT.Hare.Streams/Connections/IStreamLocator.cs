using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Finds out where streams live.</summary>
internal interface IStreamLocator
{
    /// <summary>Returns the connection for general requests, waiting for it if necessary.</summary>
    ValueTask<StreamConnection> GetConnectionAsync(CancellationToken cancellationToken);

    Task<HareEndpoint> FindLeaderAsync(
        string stream,
        CancellationToken cancellationToken);

    /// <summary>Returns the nodes to consume from, best first. Replicas come before the leader.</summary>
    Task<IReadOnlyList<HareEndpoint>> FindReadersAsync(
        string stream,
        CancellationToken cancellationToken);
}
