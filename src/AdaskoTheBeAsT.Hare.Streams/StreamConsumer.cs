using System;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Consuming;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Calls a handler for the messages of one stream in their order, and continues after the last handled one when a
/// connection was lost. It ends on its own when the stream is deleted, the reconnect policy gives up, or the handler
/// throws and the option says so.
/// </summary>
public sealed class StreamConsumer : IStreamEntity
{
    private readonly StreamConsumerOptions _options;
    private readonly StreamMessageHandler _handler;
    private readonly StreamEntityContext _context;
    private readonly StreamDelivery _delivery;
    private readonly DeliveryFeed _feed;
    private readonly EntityLifetime _lifetime;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP002:Dispose member",
        Justification = "CloseCoreAsync disposes it.")]
    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification = "The class implements IAsyncDisposable.")]
    private readonly ConsumerSession _session;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    private readonly ConnectionSupervisor<SubscriptionLink> _supervisor;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it, unless a handler that ignores it still runs.")]
    private readonly CancellationTokenSource _stopHandler = new();

    private readonly CancellationToken _handlerToken;
    private Task _worker = Task.CompletedTask;
    private bool _hasDamagedChunk;
    private ulong? _damagedAt;

    internal StreamConsumer(
        StreamConsumerOptions options,
        string? superStream,
        StreamMessageHandler handler,
        StreamEntityContext context)
    {
        _options = options;
        _handler = handler;
        _context = context;
        _handlerToken = _stopHandler.Token;
        _session = new ConsumerSession(options, superStream, context.Logger, context.TimeProvider);
        _delivery = new StreamDelivery(options.Stream, StoreOffset);
        _feed = new DeliveryFeed(
            _session,
            _delivery,
            new ChunkReader(context.Codecs, context.Options.VerifyChecksums, context.Options.MaxUncompressedBatchSize));
        _lifetime = new EntityLifetime($"consumer for the stream '{options.Stream}'", CloseCoreAsync);
        _supervisor = new ConnectionSupervisor<SubscriptionLink>(
            ConnectAsync,
            new EntityReconnectPolicy(context.Options.ReconnectPolicy, _lifetime.Fail),
            context.TimeProvider,
            context.Logger);
    }

    public string Stream => _options.Stream;

    /// <summary>Gets a task that finishes, without an error, when the consumer is closed.</summary>
    public Task Completion => _lifetime.Completion;

    /// <summary>Gets why the consumer is closed, or <see langword="null"/> while it is not.</summary>
    public HareException? CloseReason => _lifetime.CloseReason;

    /// <summary>
    /// Stores an offset for the name of the consumer without waiting for the broker. An offset that is not larger than the
    /// stored one is ignored. The next consumer with this name starts after it.
    /// </summary>
    public void StoreOffset(ulong offset)
    {
        if (_session.Tracker is not { } tracker)
        {
            throw new InvalidOperationException("The consumer has no offset tracking. Set the option Tracking.");
        }

        tracker.Store(offset);
    }

    /// <summary>
    /// Stops the deliveries, waits for the running handler, stores the tracked offset and releases everything. After the
    /// close timeout the token of the handler is canceled.
    /// </summary>
    public ValueTask DisposeAsync() => new(_lifetime.CloseByClientAsync());

    /// <summary>Waits until the broker accepted the consumer.</summary>
    async Task IStreamEntity.StartAsync(CancellationToken cancellationToken)
    {
        _worker = Task.Run(RunAsync, CancellationToken.None);
        try
        {
            await _supervisor.GetAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            throw _lifetime.CreateClosedException();
        }
    }

    private async Task<SubscriptionLink> ConnectAsync(CancellationToken cancellationToken)
    {
        var nodes = await _context.Locator.FindReadersAsync(Stream, cancellationToken).ConfigureAwait(false);
        for (var i = 0; i < nodes.Count - 1; i++)
        {
            try
            {
                return await ConnectToAsync(nodes[i], cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception)
                when (exception is not (AuthenticationFailedException or OperationCanceledException))
            {
                StreamLog.ReaderFailed(_context.Logger, Stream, nodes[i], exception);
            }
        }

        return await ConnectToAsync(nodes[^1], cancellationToken).ConfigureAwait(false);
    }

    private async Task<SubscriptionLink> ConnectToAsync(
        HareEndpoint node,
        CancellationToken cancellationToken)
    {
        var lease = await _context.ConsumerConnections.AcquireAsync(node, cancellationToken).ConfigureAwait(false);
        var link = new SubscriptionLink(
            lease,
            Stream,
            _session,
            _context.Options.CloseTimeout,
            _context.TimeProvider);
        try
        {
            await link.OpenAsync(cancellationToken).ConfigureAwait(false);
            return link;
        }
        catch
        {
            await link.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "A handler can throw anything, and the option decides what happens then.")]
    private async Task RunAsync()
    {
        while (true)
        {
            switch (Advance())
            {
                case FeedStep.Message:
                    try
                    {
                        await HandleAsync().ConfigureAwait(false);
                    }
                    catch (Exception exception)
                    {
                        if (!IsSkipped(exception))
                        {
                            _feed.CloseChunk();
                            return;
                        }
                    }

                    _feed.Complete();
                    break;
                case FeedStep.Update:
                    await _feed.Update.Link.AnswerAsync(_feed.Update, _handlerToken).ConfigureAwait(false);
                    break;
                case FeedStep.Wait:
                    await _session.Queue.WaitAsync().ConfigureAwait(false);
                    break;
                default:
                    return;
            }
        }
    }

    private ValueTask HandleAsync()
    {
        if (_options.Filter?.Predicate is { } predicate
            && !predicate(_delivery))
        {
            return ValueTask.CompletedTask;
        }

        _context.Metrics.Consumed();
        return HareTracing.HasListeners
            ? HandleTracedAsync()
            : _handler(_delivery, _handlerToken);
    }

    private async ValueTask HandleTracedAsync()
    {
        using var activity = StreamTracing.StartProcess(Stream, _delivery);
        try
        {
            await _handler(_delivery, _handlerToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (!(_handlerToken.IsCancellationRequested && exception is OperationCanceledException))
            {
                HareTracing.RecordError(activity, exception);
            }

            throw;
        }
    }

    private FeedStep Advance()
    {
        while (true)
        {
            try
            {
                return _feed.Advance();
            }
            catch (HareProtocolException exception)
            {
                if (!CanRetryDamagedChunk(exception))
                {
                    _lifetime.Fail(exception);
                    return FeedStep.End;
                }
            }
            catch (NotSupportedException exception)
            {
                _lifetime.Fail(new HareException(exception.Message, exception));
                return FeedStep.End;
            }
        }
    }

    /// <summary>
    /// Gives up the connection that delivered a damaged chunk. When the same place is damaged again, the data in the
    /// stream itself is damaged and another connection does not help.
    /// </summary>
    private bool CanRetryDamagedChunk(HareProtocolException exception)
    {
        var position = _session.Position.Next;
        if (_hasDamagedChunk && _damagedAt == position)
        {
            return false;
        }

        _hasDamagedChunk = true;
        _damagedAt = position;
        if (_feed.LastLink is { } link)
        {
            // The link ends first, so that nothing behind the damaged chunk is handled.
            link.End(exception);
            link.Connection.Frames.Abort(exception);
        }

        return true;
    }

    private bool IsSkipped(Exception exception)
    {
        if (_handlerToken.IsCancellationRequested
            && exception is OperationCanceledException)
        {
            return false;
        }

        _context.Metrics.HandlerFailed();
        StreamLog.HandlerFailed(_context.Logger, Stream, _delivery.Offset, exception);
        if (_options.OnHandlerError == StreamHandlerErrorAction.Skip)
        {
            return true;
        }

        _lifetime.Fail(
            new HareException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The handler failed for the message at the offset {_delivery.Offset} of the stream '{Stream}': {exception.Message}"),
                exception));
        return false;
    }

    private async Task CloseCoreAsync(HareException reason)
    {
        _session.Queue.Close();
        await WaitForWorkerAsync().ConfigureAwait(false);
        await StoreFinalOffsetAsync().ConfigureAwait(false);
        await _supervisor.DisposeAsync().ConfigureAwait(false);
        _session.Dispose();
        if (_worker.IsCompleted)
        {
            _stopHandler.Dispose();
        }
    }

    private async Task WaitForWorkerAsync()
    {
        var timeout = _context.Options.CloseTimeout;
        var timeProvider = _context.TimeProvider;
        await _worker.WaitAsync(timeout, timeProvider, CancellationToken.None)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (_worker.IsCompleted)
        {
            return;
        }

        // Callbacks that the handler registered at the token can block too.
        await Task.WhenAll(_stopHandler.CancelAsync(), _worker)
            .WaitAsync(timeout, timeProvider, CancellationToken.None)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!_worker.IsCompleted)
        {
            StreamLog.HandlerDoesNotEnd(_context.Logger, Stream);
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The close goes on after every error.")]
    private async Task StoreFinalOffsetAsync()
    {
        if (_session.Tracker is not { } tracker)
        {
            return;
        }

        using var timeout = new CancellationTokenSource(_context.Options.CloseTimeout, _context.TimeProvider);
        try
        {
            // Another single active consumer may already have taken over when the link is gone.
            if (tracker.NeedsConnection
                && !_options.SingleActiveConsumer)
            {
                var connection = await _context.Locator.GetConnectionAsync(timeout.Token).ConfigureAwait(false);
                await tracker.LoadAsync(connection, timeout.Token).ConfigureAwait(false);
                tracker.Open(connection);
            }

            await tracker.FlushAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            StreamLog.OffsetNotStored(_context.Logger, Stream, exception);
        }
    }
}
