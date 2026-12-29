using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Consuming;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// Receives messages from one queue and calls a handler for each. It survives reconnects. It stops by itself only when
/// the reconnect policy gives up, for example because the queue was deleted.
/// </summary>
public sealed class AmqpConsumer : IAsyncDisposable
{
    private readonly IConnectionSource _owner;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "ShutdownCoreAsync disposes it.")]
    private readonly ConsumerDispatcher _dispatcher;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "ShutdownCoreAsync disposes it.")]
    private readonly ActiveStateNotifier? _activeState;

    private readonly ReceiverRecoveryState? _recovery;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "ShutdownCoreAsync disposes it.")]
    private readonly LinkSupervisor<ConsumerLink> _links;

    private readonly Lock _linkGate = new();
    private readonly Lock _gate = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "ShutdownCoreAsync disposes it after its last user ended.")]
    private readonly CancellationTokenSource _stop = new();

    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task _watcher = Task.CompletedTask;
    private Task? _shutdown;
    private HareException? _closeReason;

    internal AmqpConsumer(
        IConnectionSource owner,
        AmqpConsumerOptions options,
        AmqpMessageHandler handler)
    {
        _owner = owner;
        Queue = options.Queue;
        LinkName = options.LinkName ?? $"consumer-{Guid.NewGuid():N}";
        _dispatcher = new ConsumerDispatcher(owner.Context, options, handler);
        _activeState = options.OnActiveChanged is { } onActiveChanged
            ? new ActiveStateNotifier(owner.Context, options.Queue, onActiveChanged)
            : null;
        _recovery = options.LinkRecovery ? new ReceiverRecoveryState() : null;
        _links = new LinkSupervisor<ConsumerLink>(
            owner,
            () => CreateLink(options),
            _linkGate);
    }

    public string Queue { get; }

    /// <summary>Gets the AMQP 1.0 link name of this consumer.</summary>
    public string LinkName { get; }

    /// <summary>Gets a task that finishes, without an error, when the consumer is closed.</summary>
    public Task Completion => _completion.Task;

    /// <summary>Gets why the consumer is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    /// <summary>
    /// Stops the consumer and waits for the running handlers. When they take longer than
    /// <see cref="AmqpClientOptions.CloseTimeout"/>, their token is canceled. Do not await it inside a handler.
    /// </summary>
    public ValueTask DisposeAsync() =>
        new(
            ShutdownAsync(
                new ConnectionClosedException("The consumer was closed.")
                {
                    IsClientInitiated = true,
                }));

    /// <summary>Attaches the first link, so that a wrong queue name fails here.</summary>
    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        await _links.GetAsync(cancellationToken).ConfigureAwait(false);
        lock (_gate)
        {
            if (_shutdown is null)
            {
                _watcher = Task.Run(WatchAsync, CancellationToken.None);
            }
        }
    }

    private ConsumerLink CreateLink(AmqpConsumerOptions options)
    {
        var linkName = options.LinkRecovery || options.LinkName is not null
            ? LinkName
            : $"consumer-{Guid.NewGuid():N}";
        if (_recovery is null)
        {
            return new ConsumerLink(
                ConsumerLinkFactory.Create(options, _dispatcher.ResumeOffset, linkName),
                options.Credit,
                _dispatcher,
                _activeState);
        }

        lock (_linkGate)
        {
            var unsettled = _recovery.BuildAttachUnsettled(
                _owner.Context.Options.MaxFrameSize,
                out var incomplete);
            return new ConsumerLink(
                ConsumerLinkFactory.Create(options, _dispatcher.ResumeOffset, linkName, unsettled, incomplete),
                options.Credit,
                _dispatcher,
                _activeState,
                _recovery);
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every failure becomes the close reason of the consumer.")]
    private async Task WatchAsync()
    {
        try
        {
            await _links.WatchAsync(_stop.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (_stop.IsCancellationRequested)
            {
                return;
            }

            AmqpLog.ConsumerStopped(_owner.Context.Logger, Queue, exception);
            _ = ShutdownAsync(exception as HareException ?? new HareException("The consumer stopped.", exception));
        }
    }

    private Task ShutdownAsync(HareException reason)
    {
        lock (_gate)
        {
            if (_shutdown is null)
            {
                Volatile.Write(ref _closeReason, reason);
                _shutdown = Task.Run(ShutdownCoreAsync, CancellationToken.None);
            }

            return _shutdown;
        }
    }

    private async Task ShutdownCoreAsync()
    {
        _links.Current?.StopReceiving();
        await _dispatcher.DisposeAsync().ConfigureAwait(false);
        await _stop.CancelAsync().ConfigureAwait(false);
        await _links.DisposeAsync().ConfigureAwait(false);
        await _watcher.ConfigureAwait(false);
        if (_activeState is not null)
        {
            await _activeState.DisposeAsync().ConfigureAwait(false);
        }

        if (_recovery is not null)
        {
            lock (_linkGate)
            {
                _recovery.ReleaseAll();
            }
        }

        _stop.Dispose();
        _owner.Forget(this);
        _completion.TrySetResult();
    }
}
