using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>
/// One connection of a <see cref="StreamConnectionPool"/>, from the first attempt to connect until it is closed. The
/// pool calls the members under its lock, except <see cref="CloseAsync"/>.
/// </summary>
[SuppressMessage(
    "Design",
    "CA1001:Types that own disposable fields should be disposable",
    Justification = "CloseAsync disposes the field.")]
internal sealed class PooledConnection
{
    private readonly HareEndpoint _endpoint;
    private readonly EntityIdSet _ids;
    private readonly CancellationTokenSource _stopConnecting = new();
    private int _users;

    public PooledConnection(
        HareEndpoint endpoint,
        int capacity,
        IStreamConnector connector)
    {
        _endpoint = endpoint;
        _ids = new EntityIdSet(capacity);
        var stopToken = _stopConnecting.Token;
        Connecting = Task.Run(() => connector.ConnectAsync(endpoint, stopToken), CancellationToken.None);
    }

    /// <summary>Gets the attempt to connect that all entities of this connection share.</summary>
    public Task<StreamConnection> Connecting { get; }

    /// <summary>Gets or sets the close, once it started.</summary>
    public Task? Closing { get; set; }

    /// <summary>Takes an id, unless this connection goes to another node, is full, or is lost.</summary>
    public bool TryJoin(
        HareEndpoint endpoint,
        out byte id)
    {
        id = 0;
        if (Closing is not null
            || endpoint != _endpoint
            || !IsUsable()
            || !_ids.TryTake(out id))
        {
            return false;
        }

        _users++;
        return true;
    }

    /// <summary>Removes an entity. An id that the broker may still know is not used again.</summary>
    /// <returns>Whether that was the last entity.</returns>
    public bool Leave(
        byte id,
        bool isIdFree)
    {
        if (isIdFree)
        {
            _ids.Return(id);
        }

        return --_users == 0;
    }

    public async Task CloseAsync()
    {
        await _stopConnecting.CancelAsync().ConfigureAwait(false);
        await ((Task)Connecting).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (Connecting.IsCompletedSuccessfully)
        {
            var connection = await Connecting.ConfigureAwait(false);
            await connection.DisposeAsync().ConfigureAwait(false);
        }

        _stopConnecting.Dispose();
    }

    private bool IsUsable() =>
        !Connecting.IsCompleted || Connecting is { IsCompletedSuccessfully: true, Result.IsOpen: true };
}
