using System;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Management;
using AdaskoTheBeAsT.Hare.Amqp.Transactions;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>One open connection of an <see cref="AmqpClient"/>. The client replaces it when it is lost.</summary>
public sealed class AmqpConnection : ISupervisedConnection
{
    private readonly Lock _gate = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it after its last user ended.")]
    private readonly CancellationTokenSource _closed = new();

    private readonly TransactionCoordinatorChannel _transactions;
    private readonly Task _lifetime;
    private Task? _disposal;

    private AmqpConnection(
        ConnectionEngine engine,
        DateTimeOffset? credentialsExpireAt)
    {
        Engine = engine;
        ManagementChannel = new ManagementChannel(engine);
        Management = new AmqpManagement(ManagementChannel);
        _transactions = new TransactionCoordinatorChannel(engine);
        engine.Context.Metrics.ConnectionOpened();
        AmqpLog.Connected(engine.Context.Logger, RemoteEndpoint);

        // RabbitMQ 4.0 ends the session of a refused refresh, so other requests must not share it.
        var refreshManagement = new AmqpManagement(new ManagementChannel(engine));
        var refresher = new CredentialRefresher(
            engine.Context.Options.Credentials,
            (
                    renewed,
                    stopToken) =>
                refreshManagement.RefreshTokenAsync(Encoding.UTF8.GetBytes(renewed.Password), stopToken),
            engine.Context.TimeProvider,
            engine.Context.Logger);
        var refresh = Task.Run(() => refresher.RunAsync(credentialsExpireAt, _closed.Token), CancellationToken.None);
        _lifetime = Task.Run(() => WatchAsync(refresh), CancellationToken.None);
    }

    public HareEndpoint RemoteEndpoint => Engine.Frames.RemoteEndpoint;

    /// <summary>Gets what the broker says about itself, for example <c>product</c> and <c>version</c>.</summary>
    public AmqpMap? BrokerProperties => Engine.BrokerProperties;

    /// <summary>
    /// Gets the management operations of this connection. They fail when it is lost. The operations of
    /// <see cref="AmqpClient.Management"/> wait for the next connection.
    /// </summary>
    public IAmqpManagement Management { get; }

    public bool IsOpen => Engine.Frames.IsOpen;

    /// <summary>Gets a task that finishes, without an error, when the connection is gone.</summary>
    public Task Completion => _lifetime;

    /// <summary>Gets why the connection is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason => Engine.Frames.CloseReason;

    internal ConnectionEngine Engine { get; }

    internal IManagementChannel ManagementChannel { get; }

    /// <summary>Declares a new AMQP 1.0 local transaction on this connection.</summary>
    public async Task<AmqpTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default)
    {
        var txnId = await _transactions.DeclareAsync(cancellationToken).ConfigureAwait(false);
        return new AmqpTransaction(_transactions, txnId);
    }

    /// <summary>Closes the connection and waits until everything is released.</summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(DisposeCoreAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The connection owns the engine.")]
    internal static async Task<AmqpConnection> OpenAsync(
        ClientContext context,
        ITransport transport,
        HareCredentials credentials,
        CancellationToken cancellationToken)
    {
        var engine = await ConnectionEngine.OpenAsync(context, transport, credentials, cancellationToken)
            .ConfigureAwait(false);
        return new AmqpConnection(engine, credentials.ExpiresAt);
    }

    private async Task DisposeCoreAsync()
    {
        await _closed.CancelAsync().ConfigureAwait(false);
        await Engine.DisposeAsync().ConfigureAwait(false);
        await _lifetime.ConfigureAwait(false);
        _closed.Dispose();
    }

    private async Task WatchAsync(Task refresh)
    {
        await Engine.Frames.Completion.ConfigureAwait(false);
        await _closed.CancelAsync().ConfigureAwait(false);
        await refresh.ConfigureAwait(false);
        var reason = CloseReason;
        var context = Engine.Context;
        context.Metrics.ConnectionClosed(reason is ConnectionClosedException { IsClientInitiated: true });
        AmqpLog.Disconnected(context.Logger, RemoteEndpoint, reason?.Message ?? string.Empty);
    }
}
