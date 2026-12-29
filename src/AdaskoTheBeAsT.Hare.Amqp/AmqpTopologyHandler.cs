using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Declares what the application needs on the broker.</summary>
/// <param name="management">The operations of the new connection.</param>
/// <param name="cancellationToken">Canceled when the client is disposed.</param>
/// <returns>A task that finishes when everything is declared.</returns>
public delegate ValueTask AmqpTopologyHandler(
    IAmqpManagement management,
    CancellationToken cancellationToken);
