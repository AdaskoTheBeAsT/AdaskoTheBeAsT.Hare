using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>Keeps one link attached. It attaches a new one when the link or its connection is lost.</summary>
/// <typeparam name="TLink">The link type.</typeparam>
internal sealed class LinkSupervisor<TLink> : IAsyncDisposable
    where TLink : AmqpLink, ISupervisedConnection
{
    private readonly IConnectionSource _connections;
    private readonly Func<TLink> _createLink;
    private readonly Lock _gate;
    private readonly LinkReconnectPolicy _policy;
    private readonly ConnectionSupervisor<TLink> _supervisor;
    private TLink? _current;

    /// <summary>Creates the supervisor. It attaches the first link with the first call to <see cref="GetAsync"/>.</summary>
    /// <param name="connections">Gives the connection.</param>
    /// <param name="createLink">Creates a link that is not attached yet.</param>
    /// <param name="gate">The lock for the state of all links.</param>
    public LinkSupervisor(
        IConnectionSource connections,
        Func<TLink> createLink,
        Lock gate)
    {
        _connections = connections;
        _createLink = createLink;
        _gate = gate;
        var context = connections.Context;
        _policy = new LinkReconnectPolicy(context.Options.ReconnectPolicy);
        _supervisor = new ConnectionSupervisor<TLink>(AttachAsync, _policy, context.TimeProvider, context.Logger);
    }

    /// <summary>Gets the newest link. It may be closed.</summary>
    public TLink? Current => Volatile.Read(ref _current);

    /// <summary>Returns the attached link. It fails when the policy gives up, and a later call starts over.</summary>
    public ValueTask<TLink> GetAsync(CancellationToken cancellationToken) => _supervisor.GetAsync(cancellationToken);

    /// <summary>Returns when the token is canceled, and fails when the policy gives up.</summary>
    public async Task WatchAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var link = await GetAsync(cancellationToken).ConfigureAwait(false);
            await link.Completion.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    public ValueTask DisposeAsync() => _supervisor.DisposeAsync();

    private async Task<TLink> AttachAsync(CancellationToken cancellationToken)
    {
        AmqpConnection connection;
        try
        {
            connection = await _connections.GetConnectionAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _policy.StopOn(exception);
            throw;
        }

        var link = _createLink();
        await connection.Engine.OpenSessionAsync(_gate, [link], cancellationToken).ConfigureAwait(false);
        Volatile.Write(ref _current, link);
        return link;
    }
}
