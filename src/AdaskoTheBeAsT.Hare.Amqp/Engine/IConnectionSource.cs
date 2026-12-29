using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>The view of publishers and consumers on the client that owns them.</summary>
internal interface IConnectionSource
{
    ClientContext Context { get; }

    /// <summary>Returns the open connection, waiting for it if necessary.</summary>
    ValueTask<AmqpConnection> GetConnectionAsync(CancellationToken cancellationToken);

    /// <summary>Tells the owner that the child closed itself.</summary>
    void Forget(IAsyncDisposable child);
}
