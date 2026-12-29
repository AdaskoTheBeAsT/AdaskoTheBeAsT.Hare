using System;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Rpc;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// Sends RPC requests and awaits correlated replies using RabbitMQ AMQP 1.0 direct reply-to (or an explicit reply
/// queue). It survives reconnects by attaching a fresh dynamic reply-to receiver on the next connection.
/// </summary>
public sealed class AmqpRequester : IAsyncDisposable
{
    private readonly IConnectionSource _owner;
    private readonly AmqpRequesterOptions _options;
    private readonly LinkReconnectPolicy _policy;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it.")]
    private readonly ConnectionSupervisor<RequesterLinkPair> _supervisor;

    private readonly Lock _gate = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it after its last user ended.")]
    private readonly CancellationTokenSource _stop = new();

    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private RequesterLinkPair? _current;
    private Task _watcher = Task.CompletedTask;
    private Task? _disposal;
    private volatile bool _isDisposed;
    private long _nextRequestId;

    internal AmqpRequester(
        IConnectionSource owner,
        AmqpRequesterOptions options)
    {
        _owner = owner;
        _options = options;
        var context = owner.Context;
        _policy = new LinkReconnectPolicy(context.Options.ReconnectPolicy);
        _supervisor = new ConnectionSupervisor<RequesterLinkPair>(
            AttachAsync,
            _policy,
            context.TimeProvider,
            context.Logger);
    }

    /// <summary>Gets the broker-assigned reply-to address on the current link, or <see langword="null"/> if not attached.</summary>
    public string? ReplyToAddress => Volatile.Read(ref _current)?.ReplyToAddress;

    /// <summary>Gets a task that finishes, without an error, when the requester is closed.</summary>
    public Task Completion => _completion.Task;

    /// <summary>Gets why the requester is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason { get; private set; }

    private string AddressText => _options.Address?.ToString() ?? "any address";

    /// <summary>Sends a request with an opaque byte body and awaits the correlated reply.</summary>
    public Task<AmqpMessage> RequestAsync(
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default) =>
        RequestAsync(new AmqpMessage(body), cancellationToken);

    /// <summary>Sends a request message and awaits the correlated reply.</summary>
    public Task<AmqpMessage> RequestAsync(
        AmqpMessage request,
        CancellationToken cancellationToken = default) =>
        RequestAsync(
            request,
            _options.RequestTimeout ?? _owner.Context.Options.RequestTimeout,
            cancellationToken);

    /// <summary>Sends a request message and awaits the correlated reply within <paramref name="timeout"/>.</summary>
    public async Task<AmqpMessage> RequestAsync(
        AmqpMessage request,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        ObjectDisposedException.ThrowIf(_isDisposed, this);
        cancellationToken.ThrowIfCancellationRequested();

        var pair = await _supervisor.GetAsync(cancellationToken).ConfigureAwait(false);
        var correlationId = ResolveCorrelationId(request);
        using var activity = HareTracing.HasListeners
            ? AmqpTracing.StartPublishMessage(_options.Address, request)
            : null;
        var outgoing = HareTracing.WithTraceContext(activity, request);
        var encoded = DirectReplyNode.EncodeRequest(outgoing, correlationId, pair.ReplyToAddress);
        var response = pair.SendAsync(correlationId, encoded);
        try
        {
            return await response
                .WaitAsync(timeout, _owner.Context.TimeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            HareTracing.RecordError(activity, exception);
            throw new TimeoutException(
                $"No reply arrived for request '{correlationId}' to {AddressText} in time.",
                exception);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
        finally
        {
            pair.Forget(correlationId);
        }
    }

    /// <summary>Closes the requester and its direct reply-to link pair.</summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _isDisposed = true;
            _disposal ??= Task.Run(DisposeCoreAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        await _supervisor.GetAsync(cancellationToken).ConfigureAwait(false);
        lock (_gate)
        {
            if (_disposal is null)
            {
                _watcher = Task.Run(WatchAsync, CancellationToken.None);
            }
        }
    }

    private AmqpValue ResolveCorrelationId(AmqpMessage request)
    {
        if (request.Properties is { } properties)
        {
            if (!properties.CorrelationId.IsNull)
            {
                return properties.CorrelationId;
            }

            if (!properties.MessageId.IsNull)
            {
                return properties.MessageId;
            }
        }

        var id = Interlocked.Increment(ref _nextRequestId);
        return string.Create(CultureInfo.InvariantCulture, $"req-{id}");
    }

    private async Task<RequesterLinkPair> AttachAsync(CancellationToken cancellationToken)
    {
        AmqpConnection connection;
        try
        {
            connection = await _owner.GetConnectionAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _policy.StopOn(exception);
            throw;
        }

        var pair = await RequesterLinkPair.AttachAsync(connection, _options, cancellationToken).ConfigureAwait(false);
        Volatile.Write(ref _current, pair);
        return pair;
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Background link watcher logs terminal stop without throwing unobserved exceptions.")]
    private async Task WatchAsync()
    {
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                var pair = await _supervisor.GetAsync(_stop.Token).ConfigureAwait(false);
                await pair.Completion.WaitAsync(_stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
        catch (Exception exception)
        {
            if (!_stop.IsCancellationRequested)
            {
                AmqpLog.RequesterStopped(_owner.Context.Logger, AddressText, exception);
            }
        }
    }

    private async Task DisposeCoreAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        await _supervisor.DisposeAsync().ConfigureAwait(false);
        await _watcher.ConfigureAwait(false);
        _stop.Dispose();
        CloseReason = new ConnectionClosedException("The requester was closed.")
        {
            IsClientInitiated = true,
        };
        _owner.Forget(this);
        _completion.TrySetResult();
    }
}
