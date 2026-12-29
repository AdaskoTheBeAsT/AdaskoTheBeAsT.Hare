using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>Keeps the connection of a client open and owns everything that uses it.</summary>
internal sealed class ConnectionSource
    : IConnectionSource,
        IAsyncDisposable
{
    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it.")]
    private readonly ConnectionSupervisor<AmqpConnection> _supervisor;

    private readonly Lock _gate = new();
    private readonly HashSet<IAsyncDisposable> _children = [];
    private Task? _disposal;

    public ConnectionSource(ClientContext context)
    {
        Context = context;
        _supervisor = new ConnectionSupervisor<AmqpConnection>(
            new AmqpConnector(context).ConnectAsync,
            context.Options.ReconnectPolicy,
            context.TimeProvider,
            context.Logger);
    }

    public ClientContext Context { get; }

    public ValueTask<AmqpConnection> GetConnectionAsync(CancellationToken cancellationToken) =>
        _supervisor.GetAsync(cancellationToken);

    /// <summary>Takes over a child and starts it. A child that does not start is closed.</summary>
    /// <param name="child">The child.</param>
    /// <param name="start">Starts the child.</param>
    /// <param name="cancellationToken">Stops the start.</param>
    /// <typeparam name="TChild">The type of the child.</typeparam>
    public async Task<TChild> StartAsync<TChild>(
        TChild child,
        Func<CancellationToken, Task> start,
        CancellationToken cancellationToken)
        where TChild : class, IAsyncDisposable
    {
        ArgumentNullException.ThrowIfNull(start);
        try
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposal is not null, typeof(AmqpClient));
                _children.Add(child);
            }

            await start(cancellationToken).ConfigureAwait(false);
            return child;
        }
        catch
        {
            await child.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public void Forget(IAsyncDisposable child)
    {
        lock (_gate)
        {
            _children.Remove(child);
        }
    }

    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(DisposeCoreAsync);
            return new ValueTask(_disposal);
        }
    }

    private async Task DisposeCoreAsync()
    {
        IAsyncDisposable[] children;
        lock (_gate)
        {
            children = [.. _children];
        }

        await Task.WhenAll(children.Select(child => child.DisposeAsync().AsTask())).ConfigureAwait(false);
        await _supervisor.DisposeAsync().ConfigureAwait(false);
        Context.Metrics.Dispose();
    }
}
