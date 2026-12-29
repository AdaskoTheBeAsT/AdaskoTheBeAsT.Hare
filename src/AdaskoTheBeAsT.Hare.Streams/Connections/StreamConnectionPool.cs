using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Shares connections between the producers, or between the consumers, of one client.</summary>
internal sealed class StreamConnectionPool : IAsyncDisposable
{
    private readonly IStreamConnector _connector;
    private readonly int _entitiesPerConnection;
    private readonly Lock _gate = new();
    private readonly List<PooledConnection> _connections = [];
    private bool _isDisposed;

    public StreamConnectionPool(
        IStreamConnector connector,
        int entitiesPerConnection)
    {
        _connector = connector;
        _entitiesPerConnection = entitiesPerConnection;
    }

    /// <summary>Joins a connection to this node, or opens one.</summary>
    public async Task<ConnectionLease> AcquireAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var (pooled, id) = Join(endpoint);
        try
        {
            var connection = await pooled.Connecting.WaitAsync(cancellationToken).ConfigureAwait(false);
            return new ConnectionLease(this, pooled, connection, id);
        }
        catch
        {
            await ReleaseAsync(pooled, id, isIdFree: true).ConfigureAwait(false);
            throw;
        }
    }

    public Task ReleaseAsync(
        PooledConnection pooled,
        byte id,
        bool isIdFree)
    {
        lock (_gate)
        {
            return pooled.Leave(id, isIdFree) ? CloseAsync(pooled) : Task.CompletedTask;
        }
    }

    /// <summary>Closes all connections, also those that are just being opened.</summary>
    public async ValueTask DisposeAsync()
    {
        Task[] closing;
        lock (_gate)
        {
            _isDisposed = true;
            closing = [.. _connections.Select(CloseAsync)];
        }

        await Task.WhenAll(closing).ConfigureAwait(false);
    }

    private (PooledConnection Pooled, byte Id) Join(HareEndpoint endpoint)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_isDisposed, this);
            foreach (var candidate in _connections)
            {
                if (candidate.TryJoin(endpoint, out var id))
                {
                    return (candidate, id);
                }
            }

            var added = new PooledConnection(endpoint, _entitiesPerConnection, _connector);
            _connections.Add(added);
            added.TryJoin(endpoint, out var firstId);
            return (added, firstId);
        }
    }

    /// <summary>Starts the close once. The caller holds the lock.</summary>
    private Task CloseAsync(PooledConnection pooled) =>
        pooled.Closing ??= Task.Run(() => CloseAndForgetAsync(pooled), CancellationToken.None);

    private async Task CloseAndForgetAsync(PooledConnection pooled)
    {
        await pooled.CloseAsync().ConfigureAwait(false);
        lock (_gate)
        {
            _connections.Remove(pooled);
        }
    }
}
