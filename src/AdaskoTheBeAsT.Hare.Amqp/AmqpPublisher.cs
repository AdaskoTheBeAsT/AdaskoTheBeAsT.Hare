using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Publishing;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// Sends messages to one address, or to an address per message. It survives reconnects: messages wait for the next
/// connection. It is safe to use from many threads. Messages keep the order of the calls, except when calls wait because
/// <see cref="AmqpPublisherOptions.MaxUnconfirmed"/> is reached.
/// </summary>
public sealed class AmqpPublisher
    : IAmqpPublisher,
        IAsyncDisposable
{
    private const int MaxBatchSegment = 128;
    private const int MaxEncodedSegmentBytes = 128 * 1024;

    private readonly IConnectionSource _owner;
    private readonly AmqpPublisherOptions _options;
    private readonly PublishPipeline _pipeline;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it.")]
    private readonly MessageBuffers _buffers = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it.")]
    private readonly LinkSupervisor<PublisherLink> _links;

    private readonly Lock _gate = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it after its last user ended.")]
    private readonly CancellationTokenSource _stop = new();

    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task _watcher = Task.CompletedTask;
    private Task? _disposal;

    internal AmqpPublisher(
        IConnectionSource owner,
        AmqpPublisherOptions options)
    {
        _owner = owner;
        _options = options;
        LinkName = options.LinkName ?? $"publisher-{Guid.NewGuid():N}";
        _pipeline = new PublishPipeline(options, owner.Context.Metrics);
        _links = new LinkSupervisor<PublisherLink>(
            owner,
            () => CreateLink(options),
            _pipeline.Window.Gate);
    }

    /// <summary>Gets the AMQP 1.0 link name of this publisher.</summary>
    public string LinkName { get; }

    /// <summary>Gets a task that finishes, without an error, when the publisher is closed.</summary>
    public Task Completion => _completion.Task;

    /// <summary>Gets why the publisher is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason { get; private set; }

    private string AddressText => _options.Address?.ToString() ?? "any address";

    /// <inheritdoc/>
    public ValueTask PublishAsync(
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default) =>
        HareTracing.HasListeners
            ? PublishBodyTracedAsync(body, cancellationToken)
            : PublishCoreAsync(OutboundMessage.FromBody(body), buffer: null, cancellationToken);

    /// <inheritdoc/>
    public ValueTask PublishAsync(
        AmqpMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        return HareTracing.HasListeners
            ? PublishMessageTracedAsync(message, cancellationToken)
            : PublishEncodedMessageAsync(message, cancellationToken);
    }

    /// <summary>Sends a message with an opaque body inside an AMQP 1.0 transaction.</summary>
    public async ValueTask PublishAsync(
        ReadOnlyMemory<byte> body,
        AmqpTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        transaction.EnsureActive();
        using var activity = HareTracing.HasListeners
            ? AmqpTracing.StartPublishBody(_options.Address, body.Length)
            : null;
        try
        {
            if (activity?.Id is { Length: > 0 })
            {
                await PublishEncodedTransactionalAsync(
                        HareTracing.CreateTracedMessage(activity, body),
                        transaction,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await PublishTransactionalCoreAsync(
                        OutboundMessage.FromBody(body),
                        buffer: null,
                        transaction,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    /// <summary>Sends a message with properties inside an AMQP 1.0 transaction.</summary>
    public async ValueTask PublishAsync(
        AmqpMessage message,
        AmqpTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(transaction);
        transaction.EnsureActive();
        using var activity = HareTracing.HasListeners
            ? AmqpTracing.StartPublishMessage(_options.Address, message)
            : null;
        var traced = HareTracing.WithTraceContext(activity, message);
        try
        {
            await PublishEncodedTransactionalAsync(traced, transaction, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    /// <inheritdoc/>
    public ValueTask PublishBatchAsync(
        IReadOnlyList<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(bodies);
        return HareTracing.HasListeners
            ? PublishBodiesBatchTracedAsync(bodies, cancellationToken)
            : PublishBodiesBatchAsync(bodies, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask PublishBatchAsync(
        IReadOnlyList<AmqpMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        return HareTracing.HasListeners
            ? PublishMessagesBatchTracedAsync(messages, cancellationToken)
            : PublishMessagesBatchAsync(messages, cancellationToken);
    }

    /// <summary>Sends a batch of opaque bodies inside an AMQP 1.0 transaction.</summary>
    public async ValueTask PublishBatchAsync(
        IReadOnlyList<ReadOnlyMemory<byte>> bodies,
        AmqpTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(bodies);
        ArgumentNullException.ThrowIfNull(transaction);
        transaction.EnsureActive();
        for (var i = 0; i < bodies.Count; i++)
        {
            await PublishAsync(bodies[i], transaction, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Sends a batch of messages inside an AMQP 1.0 transaction.</summary>
    public async ValueTask PublishBatchAsync(
        IReadOnlyList<AmqpMessage> messages,
        AmqpTransaction transaction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(transaction);
        transaction.EnsureActive();
        for (var i = 0; i < messages.Count; i++)
        {
            await PublishAsync(messages[i], transaction, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Waits, up to <see cref="AmqpClientOptions.CloseTimeout"/>, for the answers to all messages and closes the
    /// publisher.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(DisposeCoreAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    /// <summary>Attaches the first link, so that a wrong address fails here and not with the first message.</summary>
    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        await _links.GetAsync(cancellationToken).ConfigureAwait(false);
        StartWatcher();
    }

    private static void FailBatch(
        PendingPublish publish,
        int sent,
        Exception exception)
    {
        publish.Discard();
        if (sent > 0
            && exception is ConnectionClosedException)
        {
            throw new PublishOutcomeUnknownException("The publisher was closed while a batch was sent.", exception);
        }
    }

    private PublisherLink CreateLink(AmqpPublisherOptions options)
    {
        var linkName = options.LinkRecovery || options.LinkName is not null
            ? LinkName
            : $"publisher-{Guid.NewGuid():N}";
        return new PublisherLink(
            _pipeline,
            options.Address,
            linkName,
            options.LinkRecovery,
            _owner.Context.Options.MaxFrameSize);
    }

    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The buffer goes back to its pool.")]
    private ValueTask PublishEncodedMessageAsync(
        AmqpMessage message,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposal) is not null, this);
        var buffer = _buffers.Rent();
        try
        {
            message.Write(buffer);
        }
        catch
        {
            _buffers.Return(buffer);
            throw;
        }

        return PublishCoreAsync(OutboundMessage.FromEncoded(buffer.WrittenMemory), buffer, cancellationToken);
    }

    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The buffer goes back to its pool.")]
    private ValueTask PublishEncodedTransactionalAsync(
        AmqpMessage message,
        AmqpTransaction transaction,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposal) is not null, this);
        var buffer = _buffers.Rent();
        try
        {
            message.Write(buffer);
        }
        catch
        {
            _buffers.Return(buffer);
            throw;
        }

        return PublishTransactionalCoreAsync(
            OutboundMessage.FromEncoded(buffer.WrittenMemory),
            buffer,
            transaction,
            cancellationToken);
    }

    private async ValueTask PublishTransactionalCoreAsync(
        OutboundMessage message,
        PooledBufferWriter? buffer,
        AmqpTransaction transaction,
        CancellationToken cancellationToken)
    {
        ValueTask answer;
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposal) is not null, this);
            cancellationToken.ThrowIfCancellationRequested();
            await _pipeline.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
            await _pipeline.Window.EnterAsync(cancellationToken).ConfigureAwait(false);
            var keepsContent = buffer is null && !cancellationToken.CanBeCanceled;
            var publish = PendingPublish.Rent();
            try
            {
                _pipeline.PublishTransactional(message, publish, keepsContent, transaction);
            }
            catch
            {
                publish.Discard();
                throw;
            }

            answer = publish.WaitAsync(cancellationToken);
        }
        finally
        {
            if (buffer is not null)
            {
                _buffers.Return(buffer);
            }
        }

        await answer.ConfigureAwait(false);
    }

    private async ValueTask PublishBodyTracedAsync(
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken)
    {
        using var activity = AmqpTracing.StartPublishBody(_options.Address, body.Length);
        try
        {
            if (activity?.Id is { Length: > 0 })
            {
                await PublishEncodedMessageAsync(HareTracing.CreateTracedMessage(activity, body), cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await PublishCoreAsync(OutboundMessage.FromBody(body), buffer: null, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishMessageTracedAsync(
        AmqpMessage message,
        CancellationToken cancellationToken)
    {
        using var activity = AmqpTracing.StartPublishMessage(_options.Address, message);
        var traced = HareTracing.WithTraceContext(activity, message);
        try
        {
            await PublishEncodedMessageAsync(traced, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishBodiesBatchTracedAsync(
        IReadOnlyList<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken)
    {
        using var activity = AmqpTracing.StartPublishBatch(_options.Address, bodies.Count);
        try
        {
            if (activity?.Id is { Length: > 0 }
                && bodies.Count > 0)
            {
                await PublishMessagesBatchAsync(AmqpTracing.WithTraceContext(activity, bodies), cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await PublishBodiesBatchAsync(bodies, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishMessagesBatchTracedAsync(
        IReadOnlyList<AmqpMessage> messages,
        CancellationToken cancellationToken)
    {
        using var activity = AmqpTracing.StartPublishBatch(_options.Address, messages.Count);
        var traced = AmqpTracing.WithTraceContext(activity, messages);
        try
        {
            await PublishMessagesBatchAsync(traced, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

#pragma warning disable RCS1229 // Zero-allocation publish fast path returns ValueTask directly without an async state machine.
    private ValueTask PublishCoreAsync(
        in OutboundMessage message,
        PooledBufferWriter? buffer,
        CancellationToken cancellationToken)
#pragma warning restore RCS1229
    {
        var isBufferBusy = false;
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposal) is not null, this);
            if (cancellationToken.IsCancellationRequested)
            {
                return ValueTask.FromCanceled(cancellationToken);
            }

            if (_pipeline.HasCapacity
                && _pipeline.Window.TryEnter())
            {
                return SendAsync(message, buffer, cancellationToken);
            }

            isBufferBusy = true;
            return PublishSlowAsync(message, buffer, cancellationToken);
        }
        catch (HareException exception)
        {
            return ValueTask.FromException(exception);
        }
        finally
        {
            if (buffer is not null
                && !isBufferBusy)
            {
                _buffers.Return(buffer);
            }
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishSlowAsync(
        OutboundMessage message,
        PooledBufferWriter? buffer,
        CancellationToken cancellationToken)
    {
        ValueTask answer;
        try
        {
            await _pipeline.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
            await _pipeline.Window.EnterAsync(cancellationToken).ConfigureAwait(false);
            answer = SendAsync(message, buffer, cancellationToken);
        }
        finally
        {
            if (buffer is not null)
            {
                _buffers.Return(buffer);
            }
        }

        await answer.ConfigureAwait(false);
    }

    private ValueTask SendAsync(
        in OutboundMessage message,
        PooledBufferWriter? buffer,
        CancellationToken cancellationToken)
    {
        // A caller that can stop waiting may then change the body, and an encoding buffer is reused at once.
        var keepsContent = buffer is null && !cancellationToken.CanBeCanceled;
        var publish = PendingPublish.Rent();
        try
        {
            Send(message, publish, keepsContent);
        }
        catch
        {
            publish.Discard();
            throw;
        }

        return publish.WaitAsync(cancellationToken);
    }

    private void Send(
        in OutboundMessage message,
        PendingPublish publish,
        bool keepsContent)
    {
        if (_pipeline.Publish(message, publish, keepsContent))
        {
            StartWatcher();
        }
    }

    private void SendBatch<TBatch>(
        scoped TBatch batch,
        PendingPublish publish,
        bool keepsContent)
        where TBatch : IOutboundMessageBatch, allows ref struct
    {
        if (_pipeline.PublishBatch(batch, publish, keepsContent))
        {
            StartWatcher();
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishBodiesBatchAsync(
        IReadOnlyList<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposal) is not null, this);
        if (bodies.Count == 0)
        {
            return;
        }

        var publish = PendingPublish.Rent(bodies.Count);
        var sent = 0;
        try
        {
            while (sent < bodies.Count)
            {
                await _pipeline.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
                var count = await _pipeline.Window
                    .EnterManyAsync(Math.Min(bodies.Count - sent, MaxBatchSegment), cancellationToken)
                    .ConfigureAwait(false);
                SendBatch(new BodyMessageBatch(bodies, sent, count), publish, keepsContent: false);
                sent += count;
            }
        }
        catch (Exception exception)
        {
            FailBatch(publish, sent, exception);
            throw;
        }

        await publish.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The buffer goes back to its pool.")]
    private async ValueTask PublishMessagesBatchAsync(
        IReadOnlyList<AmqpMessage> messages,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposal) is not null, this);
        if (messages.Count == 0)
        {
            return;
        }

        var publish = PendingPublish.Rent(messages.Count);
        var buffer = _buffers.Rent();
        var sent = 0;
        try
        {
            while (sent < messages.Count)
            {
                await _pipeline.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
                var count = await _pipeline.Window
                    .EnterManyAsync(Math.Min(messages.Count - sent, MaxBatchSegment), cancellationToken)
                    .ConfigureAwait(false);
                SendEncodedSegment(messages, ref sent, count, buffer, publish);
            }
        }
        catch (Exception exception)
        {
            FailBatch(publish, sent, exception);
            throw;
        }
        finally
        {
            _buffers.Return(buffer);
        }

        await publish.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private void SendEncodedSegment(
        IReadOnlyList<AmqpMessage> messages,
        ref int sent,
        int permits,
        PooledBufferWriter buffer,
        PendingPublish publish)
    {
        Span<int> offsets = stackalloc int[permits + 1];
        var remaining = permits;
        while (remaining > 0)
        {
            buffer.Reset();
            offsets[0] = 0;
            var encoded = 0;
            try
            {
                while (encoded < remaining
                       && (encoded == 0 || buffer.WrittenCount < MaxEncodedSegmentBytes))
                {
                    var message = messages[sent + encoded];
                    ArgumentNullException.ThrowIfNull(message);
                    message.Write(buffer);
                    encoded++;
                    offsets[encoded] = buffer.WrittenCount;
                }
            }
            catch
            {
                _pipeline.Window.Leave(remaining);
                throw;
            }

            try
            {
                SendBatch(
                    new EncodedMessageBatch(buffer.WrittenMemory, offsets[..(encoded + 1)]),
                    publish,
                    keepsContent: false);
            }
            catch
            {
                if (remaining > encoded)
                {
                    _pipeline.Window.Leave(remaining - encoded);
                }

                throw;
            }

            sent += encoded;
            remaining -= encoded;
        }
    }

    private void StartWatcher()
    {
        lock (_gate)
        {
            if (_disposal is null)
            {
                _watcher = Task.Run(WatchAsync, CancellationToken.None);
            }
        }
    }

    /// <summary>Keeps a link attached, and fails the waiting messages when that is not possible.</summary>
    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every failure goes to the callers that wait.")]
    private async Task WatchAsync()
    {
        try
        {
            await _links.WatchAsync(_stop.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (!_stop.IsCancellationRequested)
            {
                AmqpLog.PublisherStopped(_owner.Context.Logger, AddressText, exception);
                _pipeline.Suspend(exception);
            }
        }
    }

    private async Task DisposeCoreAsync()
    {
        if (!await TryDrainAsync().ConfigureAwait(false))
        {
            AmqpLog.PublisherNotDrained(_owner.Context.Logger, AddressText);
        }

        _pipeline.Close();
        await _stop.CancelAsync().ConfigureAwait(false);
        await _links.DisposeAsync().ConfigureAwait(false);
        await _watcher.ConfigureAwait(false);
        _buffers.Dispose();
        _stop.Dispose();
        CloseReason = new ConnectionClosedException("The publisher was closed.")
        {
            IsClientInitiated = true,
        };
        _owner.Forget(this);
        _completion.TrySetResult();
    }

    /// <summary>Waits for all answers by taking every place of the window.</summary>
    private async Task<bool> TryDrainAsync()
    {
        var context = _owner.Context;
        using var timeout = new CancellationTokenSource(context.Options.CloseTimeout, context.TimeProvider);
        try
        {
            for (var i = 0; i < _pipeline.Window.Capacity; i++)
            {
                await _pipeline.Window.EnterAsync(timeout.Token).ConfigureAwait(false);
            }

            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }
}
