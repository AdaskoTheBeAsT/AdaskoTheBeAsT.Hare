using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>Creates in-memory connections and runs a broker script on the other end of each.</summary>
public sealed class InMemoryTransportFactory : ITransportFactory
{
    private readonly Func<InMemoryTransport, int, Task> _broker;
    private readonly ConcurrentQueue<InMemoryTransport> _transports = new();
    private readonly ConcurrentQueue<Task> _brokerTasks = new();
    private int _count;

    /// <param name="broker">The script. It gets the transport and the zero-based number of the connection.</param>
    public InMemoryTransportFactory(Func<InMemoryTransport, int, Task> broker)
    {
        _broker = broker;
    }

    public IReadOnlyCollection<InMemoryTransport> Transports => _transports;

    public int OpenCount => _transports.Count(t => !t.IsDisposed);

    /// <summary>Gets the running scripts. A failed assertion inside a script shows up here.</summary>
    public Task BrokerCompletion => Task.WhenAll(_brokerTasks);

    public ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var transport = new InMemoryTransport(endpoint);
        var index = Interlocked.Increment(ref _count) - 1;
        _transports.Enqueue(transport);
        _brokerTasks.Enqueue(Task.Run(() => _broker(transport, index), CancellationToken.None));
        return ValueTask.FromResult<ITransport>(transport);
    }
}
