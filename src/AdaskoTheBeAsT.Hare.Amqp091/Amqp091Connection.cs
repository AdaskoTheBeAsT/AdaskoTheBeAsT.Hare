using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// One connection to a broker. It does not reconnect. <see cref="Amqp091Client"/> creates connections and replaces
/// lost ones.
/// </summary>
public sealed class Amqp091Connection : ISupervisedConnection
{
    private readonly ConnectionContext _context;
    private readonly Lock _gate = new();
    private readonly HashSet<Amqp091Channel> _channels = [];
    private readonly Task _credentialRefresh;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "WatchAsync disposes it after its last user ended.")]
    private readonly CancellationTokenSource _stop = new();

    private Task? _disposal;

    internal Amqp091Connection(
        ConnectionContext context,
        HareCredentials credentials)
    {
        _context = context;
        context.Metrics.ConnectionOpened();
        Amqp091Log.Connected(context.Logger, Endpoint);
        var refresher = new CredentialRefresher(
            context.Options.Credentials,
            (
                renewed,
                stopToken) => UpdateSecretAsync(renewed.Password, stopToken),
            context.TimeProvider,
            context.Logger);
        _credentialRefresh = refresher.RunAsync(credentials.ExpiresAt, _stop.Token);
        Completion = Task.Run(WatchAsync, CancellationToken.None);
    }

    public HareEndpoint Endpoint => _context.Frames.RemoteEndpoint;

    /// <summary>Gets what the broker told about itself, for example <c>product</c> and <c>version</c>.</summary>
    public AmqpMap ServerProperties => _context.ServerProperties;

    /// <summary>Gets the negotiated size of the largest frame.</summary>
    public int MaxFrameSize => _context.MaxFrameSize;

    /// <summary>Gets a value indicating whether channels can be opened. It is false as soon as the connection closes.</summary>
    public bool IsOpen => _context.Frames.IsOpen && Volatile.Read(ref _disposal) is null;

    /// <summary>Gets why the connection is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason => _context.Frames.CloseReason;

    /// <summary>Gets a task that finishes, without an error, when no socket, task or timer is left.</summary>
    public Task Completion { get; }

    /// <summary>
    /// Gets a value indicating whether the broker accepts no messages, for example because it has too little memory or
    /// disk space. Publishers wait during that time.
    /// </summary>
    public bool IsBlocked => _context.Blocked.IsPaused;

    /// <summary>Gets why the broker accepts no messages, or <see langword="null"/> while it does.</summary>
    public string? BlockedReason => _context.Control.BlockedReason;

    /// <summary>Opens a channel. Publisher confirms are on by default.</summary>
    public async Task<Amqp091Channel> OpenChannelAsync(
        Amqp091ChannelOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        options ??= new Amqp091ChannelOptions();
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        ChannelSession session;
        Amqp091Channel channel;
        lock (_gate)
        {
            if (_disposal is not null)
            {
                throw new ConnectionClosedException("The connection is closing.")
                {
                    IsClientInitiated = true,
                };
            }

            session = _context.Channels.TryAdd(number => new ChannelSession(_context, number, options))
                      ?? throw _context.Frames.CreateClosedException();
            channel = new Amqp091Channel(session, Forget);
            _channels.Add(channel);
        }

        try
        {
            await session.CallAsync(ChannelMethods.Open(), cancellationToken).ConfigureAwait(false);
            if (options.PublisherConfirms)
            {
                await session.CallAsync(ChannelMethods.ConfirmSelect(), cancellationToken).ConfigureAwait(false);
            }

            return channel;
        }
        catch
        {
            // Not awaited, because a broker that did not answer the first request may not answer the close either. The
            // connection keeps the channel until it is closed.
            _ = channel.DisposeAsync().AsTask();
            throw;
        }
    }

    /// <summary>
    /// Replaces the password or the access token of this connection. The client does it on its own when the credentials
    /// have an expiry.
    /// </summary>
    public Task UpdateSecretAsync(
        string newSecret,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(newSecret);
        var call = ConnectionMethods.UpdateSecret(newSecret, "Renewed by the client.");
        return _context.Control.CallAsync(
            new MethodFrame(0, call, _context.MaxFrameSize),
            new PendingRequest<bool>(call, static (ref _) => true),
            _context.Options.RequestTimeout,
            cancellationToken);
    }

    /// <summary>
    /// Closes all channels, says goodbye to the broker and closes the socket. A broker that does not answer cannot hold
    /// it up for longer than the close timeout per step.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposal is null)
            {
                Volatile.Write(ref _disposal, Task.Run(CloseAsync, CancellationToken.None));
            }

            return new ValueTask(_disposal);
        }
    }

    private void Forget(Amqp091Channel channel)
    {
        lock (_gate)
        {
            _channels.Remove(channel);
        }
    }

    private async Task CloseAsync()
    {
        Amqp091Channel[] channels;
        lock (_gate)
        {
            channels = [.. _channels];
        }

        await Task.WhenAll(channels.Select(channel => channel.DisposeAsync().AsTask())).ConfigureAwait(false);
        await _context.Control.CloseAsync(_context.Options.CloseTimeout).ConfigureAwait(false);
        await _context.Frames.DisposeAsync().ConfigureAwait(false);
        await Completion.ConfigureAwait(false);
    }

    private async Task WatchAsync()
    {
        await _context.Frames.Completion.ConfigureAwait(false);
        await _stop.CancelAsync().ConfigureAwait(false);
        await _credentialRefresh.ConfigureAwait(false);
        _stop.Dispose();
        var isClientInitiated = CloseReason is ConnectionClosedException { IsClientInitiated: true };
        _context.Metrics.ConnectionClosed(isClientInitiated);
        if (isClientInitiated)
        {
            Amqp091Log.ConnectionClosed(_context.Logger, Endpoint);
        }
        else
        {
            Amqp091Log.ConnectionLost(_context.Logger, Endpoint, CloseReason?.Message ?? string.Empty);
        }
    }
}
