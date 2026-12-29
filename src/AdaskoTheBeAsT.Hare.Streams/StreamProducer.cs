using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Threading;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Publishing;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Publishes to one stream and connects again after a loss. Publishes wait while there is no connection. It ends on its
/// own when the stream is deleted or the reconnect policy gives up.
/// </summary>
/// <remarks>All members can be used from several threads at the same time.</remarks>
public sealed class StreamProducer
    : IStreamProducer,
        IStreamEntity
{
    private const int BatchSegment = 512;

    private readonly StreamProducerOptions _options;
    private readonly StreamEntityContext _context;
    private readonly PublishPipeline _pipeline;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    private readonly ConnectionSupervisor<PublisherLink> _supervisor;

    private readonly EntityLifetime _lifetime;

    internal StreamProducer(
        StreamProducerOptions options,
        StreamEntityContext context)
    {
        _options = options;
        _context = context;
        _pipeline = new PublishPipeline(
            options.Stream,
            options.Name is not null,
            options.MaxUnconfirmed,
            options.RepublishUnconfirmed ?? options.Name is not null,
            context.Metrics);
        _lifetime = new EntityLifetime($"producer for the stream '{options.Stream}'", CloseCoreAsync);
        _supervisor = new ConnectionSupervisor<PublisherLink>(
            ConnectAsync,
            new EntityReconnectPolicy(context.Options.ReconnectPolicy, _lifetime.Fail),
            context.TimeProvider,
            context.Logger);
    }

    public string Stream => _options.Stream;

    /// <summary>Gets a task that finishes, without an error, when the producer is closed.</summary>
    public Task Completion => _lifetime.Completion;

    /// <summary>Gets why the producer is closed, or <see langword="null"/> while it is not.</summary>
    public HareException? CloseReason => _lifetime.CloseReason;

    public ValueTask PublishAsync(
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default) =>
        PublishAsync(new StreamOutgoingMessage(body), cancellationToken);

    public ValueTask PublishAsync(
        StreamOutgoingMessage message,
        CancellationToken cancellationToken = default) =>
        HareTracing.HasListeners
            ? PublishMessageTracedAsync(message, cancellationToken)
            : PublishContentAsync(new MessageContent(message), message.PublishingId, cancellationToken);

    public ValueTask PublishBatchAsync(
        ReadOnlyMemory<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken = default) =>
        HareTracing.HasListeners
            ? PublishBodyBatchTracedAsync(bodies, cancellationToken)
            : PublishBatchCoreAsync(new BodyBatch(bodies), cancellationToken);

    public ValueTask PublishBatchAsync(
        ReadOnlyMemory<StreamOutgoingMessage> messages,
        CancellationToken cancellationToken = default) =>
        HareTracing.HasListeners
            ? PublishMessageBatchTracedAsync(messages, cancellationToken)
            : PublishBatchCoreAsync(new MessageBatch(messages), cancellationToken);

    public ValueTask PublishCompressedBatchAsync(
        ReadOnlyMemory<ReadOnlyMemory<byte>> bodies,
        StreamCompression compression,
        CancellationToken cancellationToken = default) =>
        HareTracing.HasListeners
            ? PublishCompressedBodyBatchTracedAsync(bodies, compression, cancellationToken)
            : PublishEntryAsync(new BodyBatch(bodies), compression, cancellationToken);

    public ValueTask PublishCompressedBatchAsync(
        ReadOnlyMemory<StreamOutgoingMessage> messages,
        StreamCompression compression,
        CancellationToken cancellationToken = default) =>
        HareTracing.HasListeners
            ? PublishCompressedMessageBatchTracedAsync(messages, compression, cancellationToken)
            : PublishEntryAsync(new MessageBatch(messages), compression, cancellationToken);

    public async Task<ulong> GetLastPublishingIdAsync(CancellationToken cancellationToken = default)
    {
        if (_options.Name is not { } name)
        {
            throw new InvalidOperationException(
                "The broker keeps the last publishing id only for a producer with a name.");
        }

        var link = await GetLinkAsync(cancellationToken).ConfigureAwait(false);
        return await link.Connection
            .QueryPublisherSequenceAsync(name, _options.Stream, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Waits for the confirms of what was published, at most for the close timeout, and then releases everything.
    /// Messages without a confirm fail with <see cref="PublishOutcomeUnknownException"/>.
    /// </summary>
    public ValueTask DisposeAsync() => new(_lifetime.CloseByClientAsync());

    /// <summary>Waits until the broker accepted the producer.</summary>
    async Task IStreamEntity.StartAsync(CancellationToken cancellationToken) =>
        await GetLinkAsync(cancellationToken).ConfigureAwait(false);

    private async ValueTask PublishMessageTracedAsync(
        StreamOutgoingMessage message,
        CancellationToken cancellationToken)
    {
        using var activity = StreamTracing.StartPublish(Stream, in message);
        var traced = message.WithTraceContext(activity);
        try
        {
            await PublishContentAsync(new MessageContent(traced), traced.PublishingId, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishBodyBatchTracedAsync(
        ReadOnlyMemory<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken)
    {
        using var activity = StreamTracing.StartPublishBatch(Stream, bodies.Length);
        try
        {
            if (activity?.Id is { Length: > 0 }
                && !bodies.IsEmpty)
            {
                await PublishBatchCoreAsync(
                        new MessageBatch(StreamTracing.WithTraceContext(activity, bodies)),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await PublishBatchCoreAsync(new BodyBatch(bodies), cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishMessageBatchTracedAsync(
        ReadOnlyMemory<StreamOutgoingMessage> messages,
        CancellationToken cancellationToken)
    {
        using var activity = StreamTracing.StartPublishBatch(Stream, messages.Length);
        var traced = StreamTracing.WithTraceContext(activity, messages);
        try
        {
            await PublishBatchCoreAsync(new MessageBatch(traced), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishCompressedBodyBatchTracedAsync(
        ReadOnlyMemory<ReadOnlyMemory<byte>> bodies,
        StreamCompression compression,
        CancellationToken cancellationToken)
    {
        using var activity = StreamTracing.StartPublishBatch(Stream, bodies.Length);
        try
        {
            if (activity?.Id is { Length: > 0 }
                && !bodies.IsEmpty)
            {
                await PublishEntryAsync(
                        new MessageBatch(StreamTracing.WithTraceContext(activity, bodies)),
                        compression,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await PublishEntryAsync(new BodyBatch(bodies), compression, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishCompressedMessageBatchTracedAsync(
        ReadOnlyMemory<StreamOutgoingMessage> messages,
        StreamCompression compression,
        CancellationToken cancellationToken)
    {
        using var activity = StreamTracing.StartPublishBatch(Stream, messages.Length);
        var traced = StreamTracing.WithTraceContext(activity, messages);
        try
        {
            await PublishEntryAsync(new MessageBatch(traced), compression, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async Task<PublisherLink> ConnectAsync(CancellationToken cancellationToken)
    {
        var node = await _context.Locator.FindLeaderAsync(Stream, cancellationToken).ConfigureAwait(false);
        var lease = await _context.ProducerConnections.AcquireAsync(node, cancellationToken).ConfigureAwait(false);
        var link = new PublisherLink(
            lease,
            Stream,
            _options.Name,
            _pipeline,
            _context.Options.CloseTimeout,
            _context.TimeProvider);
        try
        {
            await link.OpenAsync(cancellationToken).ConfigureAwait(false);
            var lastStoredId = _options.Name is { } name
                ? await link.Connection.QueryPublisherSequenceAsync(name, Stream, cancellationToken)
                    .ConfigureAwait(false)
                : 0;
            await _pipeline.ActivateAsync(link, lastStoredId, cancellationToken).ConfigureAwait(false);
            return link;
        }
        catch
        {
            await link.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<PublisherLink> GetLinkAsync(CancellationToken cancellationToken)
    {
        if (_lifetime.CloseReason is not null)
        {
            throw _lifetime.CreateClosedException();
        }

        try
        {
            return await _supervisor.GetAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            throw _lifetime.CreateClosedException();
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The returned task carries the exception.")]
#pragma warning disable RCS1229 // Zero-allocation publish fast path returns ValueTask directly without an async state machine.
    private ValueTask PublishContentAsync<TContent>(
        TContent content,
        ulong? publishingId,
        CancellationToken cancellationToken)
#pragma warning restore RCS1229
        where TContent : struct, IPublishContent
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        if (_lifetime.CloseReason is not null)
        {
            return ValueTask.FromException(_lifetime.CreateClosedException());
        }

        if (_pipeline.Active is not { } link
            || !link.Connection.Frames.HasCapacity
            || !_pipeline.Window.HasPermits)
        {
            return PublishSlowAsync(content, publishingId, cancellationToken);
        }

        var pending = PendingPublish.Rent();
        try
        {
            if (_pipeline.TryPublishFast(link, publishingId, content, pending))
            {
                return pending.WaitAsync(cancellationToken);
            }
        }
        catch (Exception exception)
        {
            pending.Discard();
            return ValueTask.FromException(exception);
        }

        pending.Discard();
        return PublishSlowAsync(content, publishingId, cancellationToken);
    }

    private ValueTask PublishEntryAsync<TBatch>(
        TBatch batch,
        StreamCompression compression,
        CancellationToken cancellationToken)
        where TBatch : struct, IMessageBatch
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        try
        {
            BatchEntryLayout.Validate(batch);
        }
        catch (ArgumentException exception)
        {
            return ValueTask.FromException(exception);
        }

        return compression == StreamCompression.None
            ? PublishContentAsync(new BatchContent<TBatch>(batch), publishingId: null, cancellationToken)
            : PublishCompressedEntryAsync(batch, compression, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishCompressedEntryAsync<TBatch>(
        TBatch batch,
        StreamCompression compression,
        CancellationToken cancellationToken)
        where TBatch : struct, IMessageBatch
    {
        // Entries can be large, so they are encoded when there is room to send them and not while they wait for it.
        var codec = _context.Codecs.Get(compression);
        var link = await GetLinkAsync(cancellationToken).ConfigureAwait(false);
        await link.Connection.Frames.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
        using var entry = CompressedBatchEncoder.Encode(batch, codec);
        await PublishContentAsync(
                new EncodedContent(entry.WrittenMemory, PublishFrameLayout.PlainVersion),
                publishingId: null,
                cancellationToken)
            .ConfigureAwait(false);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishSlowAsync<TContent>(
        TContent content,
        ulong? publishingId,
        CancellationToken cancellationToken)
        where TContent : struct, IPublishContent
    {
        while (true)
        {
            var link = await GetLinkAsync(cancellationToken).ConfigureAwait(false);
            await link.Connection.Frames.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
            await _pipeline.Window.EnterAsync(cancellationToken).ConfigureAwait(false);
            var pending = PendingPublish.Rent();
            try
            {
                if (!_pipeline.TryPublish(link, publishingId, content, pending))
                {
                    pending.Discard();
                    continue;
                }
            }
            catch
            {
                pending.Discard();
                throw;
            }

            await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The returned task carries the exception.")]
#pragma warning disable RCS1229 // Zero-allocation batch publish fast path returns ValueTask directly without an async state machine.
    private ValueTask PublishBatchCoreAsync<TBatch>(
        TBatch batch,
        CancellationToken cancellationToken)
#pragma warning restore RCS1229
        where TBatch : struct, IMessageBatch
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        if (batch.Count == 0)
        {
            return ValueTask.CompletedTask;
        }

        if (_lifetime.CloseReason is not null)
        {
            return ValueTask.FromException(_lifetime.CreateClosedException());
        }

        if (batch.Count <= BatchSegment
            && _pipeline.Active is { } link
            && link.Connection.Frames.HasCapacity
            && _pipeline.Window.HasPermits)
        {
            var pending = PendingPublish.Rent(batch.Count);
            try
            {
                var published = _pipeline.TryPublishManyFast(link, batch, 0, batch.Count, pending);
                if (published == batch.Count)
                {
                    return pending.WaitAsync(cancellationToken);
                }

                if (published > 0)
                {
                    return FinishBatchSlowAsync(batch, published, link, pending, cancellationToken);
                }
            }
            catch (Exception exception)
            {
                pending.Discard();
                return ValueTask.FromException(exception);
            }

            pending.Discard();
        }

        return FinishBatchSlowAsync(
            batch,
            written: 0,
            usedLink: null,
            PendingPublish.Rent(batch.Count),
            cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask FinishBatchSlowAsync<TBatch>(
        TBatch batch,
        int written,
        PublisherLink? usedLink,
        PendingPublish pending,
        CancellationToken cancellationToken)
        where TBatch : struct, IMessageBatch
    {
        try
        {
            while (written < batch.Count)
            {
                var link = await GetLinkAsync(cancellationToken).ConfigureAwait(false);
                if (usedLink is not null
                    && !ReferenceEquals(usedLink, link)
                    && !_pipeline.Republishes)
                {
                    throw new PublishOutcomeUnknownException("The connection was lost in the middle of the batch.");
                }

                await link.Connection.Frames.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
                var places = await _pipeline.Window
                    .EnterManyAsync(Math.Min(BatchSegment, batch.Count - written), cancellationToken)
                    .ConfigureAwait(false);
                var added = _pipeline.PublishMany(link, batch, written, places, pending);
                written += added;
                usedLink = added > 0 ? link : usedLink;
            }
        }
        catch
        {
            pending.Discard();
            throw;
        }

        await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task CloseCoreAsync(HareException reason)
    {
        var drained = _pipeline.StopAsync();
        if (reason is ConnectionClosedException { IsClientInitiated: true })
        {
            await drained
                .WaitAsync(_context.Options.CloseTimeout, _context.TimeProvider, CancellationToken.None)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        await _supervisor.DisposeAsync().ConfigureAwait(false);
        _pipeline.Fail(reason, _lifetime.CreateClosedException());
    }
}
