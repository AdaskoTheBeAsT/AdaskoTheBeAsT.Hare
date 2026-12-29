using System;
using System.Buffers.Binary;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Threading;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>
/// The publishing ids and the unconfirmed messages of one producer. They live as long as the producer, while links come
/// and go. The gate of the window guards the state.
/// </summary>
internal sealed class PublishPipeline
{
    private const int RepublishChunk = 64;
    private const int StackSegmentLimit = 512;

    private readonly string _stream;
    private readonly bool _acceptsPublishingIds;
    private readonly HareMetrics _metrics;
    private readonly UnconfirmedMessages? _unconfirmed;
    private PublisherLink? _active;
    private TaskCompletionSource? _drained;
    private ulong _lastId;
    private bool _isStopping;

    public PublishPipeline(
        string stream,
        bool hasName,
        int maxUnconfirmed,
        bool republish,
        HareMetrics metrics)
    {
        _stream = stream;
        _acceptsPublishingIds = hasName;
        _metrics = metrics;
        _unconfirmed = republish ? new UnconfirmedMessages() : null;
        Window = new PublishWindow(maxUnconfirmed);
    }

    public PublishWindow Window { get; }

    /// <summary>Gets a value indicating whether messages without an answer survive the loss of a connection.</summary>
    public bool Republishes => _unconfirmed is not null;

    /// <summary>Gets the link to publish on, or <see langword="null"/> while there is none.</summary>
    public PublisherLink? Active => Volatile.Read(ref _active);

    /// <summary>
    /// Takes a window place and writes one message under a single lock acquisition. Returns <see langword="false"/>
    /// when the link is no longer active or no place is free.
    /// </summary>
    public bool TryPublishFast<TContent>(
        PublisherLink link,
        ulong? publishingId,
        TContent content,
        PendingPublish pending)
        where TContent : struct, IPublishContent
    {
        OutboundFlush flush;
        lock (Window.Gate)
        {
            if (_isStopping
                || !ReferenceEquals(_active, link)
                || !Window.TryEnterLocked())
            {
                return false;
            }

            if (!TryPublishLocked(link, publishingId, content, pending, out flush))
            {
                return false;
            }
        }

        link.Connection.Frames.FlushOutput(flush);
        _metrics.Published();
        return true;
    }

    /// <summary>
    /// Writes one message. The caller took a place in the window, which this method uses or gives back. Returns
    /// <see langword="false"/> when the link is not the active one any more.
    /// </summary>
    public bool TryPublish<TContent>(
        PublisherLink link,
        ulong? publishingId,
        TContent content,
        PendingPublish pending)
        where TContent : struct, IPublishContent
    {
        OutboundFlush flush;
        lock (Window.Gate)
        {
            if (_isStopping || !ReferenceEquals(_active, link))
            {
                Window.Leave();
                return false;
            }

            if (!TryPublishLocked(link, publishingId, content, pending, out flush))
            {
                return false;
            }
        }

        link.Connection.Frames.FlushOutput(flush);
        _metrics.Published();
        return true;
    }

    /// <summary>
    /// Takes up to <paramref name="count"/> places and writes them under one lock acquisition. Returns <c>0</c> when
    /// the link is no longer active or no place is free.
    /// </summary>
    public int TryPublishManyFast<TBatch>(
        PublisherLink link,
        TBatch batch,
        int start,
        int count,
        PendingPublish pending)
        where TBatch : struct, IMessageBatch
    {
        if (count == 1)
        {
            var single = batch.Get(start);
            return TryPublishFast(link, single.PublishingId, new MessageContent(single), pending) ? 1 : 0;
        }

        var flush = default(OutboundFlush);
        int published;
        try
        {
            lock (Window.Gate)
            {
                if (_isStopping || !ReferenceEquals(_active, link))
                {
                    return 0;
                }

                var places = Window.TryEnterManyLocked(count);
                if (places == 0)
                {
                    return 0;
                }

                published = PublishManyLocked(link, batch, start, places, pending, ref flush);
            }
        }
        finally
        {
            if (flush.IsPending)
            {
                link.Connection.Frames.FlushOutput(flush);
            }
        }

        if (published > 0)
        {
            _metrics.Published(published);
        }

        return published;
    }

    /// <summary>
    /// Writes messages of a batch, for which the caller took <paramref name="count"/> places. Places that are not used are
    /// given back.
    /// </summary>
    /// <returns>The number of written messages. It is lower when the link is not active any more.</returns>
    public int PublishMany<TBatch>(
        PublisherLink link,
        TBatch batch,
        int start,
        int count,
        PendingPublish pending)
        where TBatch : struct, IMessageBatch
    {
        if (count == 1)
        {
            var single = batch.Get(start);
            return TryPublish(link, single.PublishingId, new MessageContent(single), pending) ? 1 : 0;
        }

        var flush = default(OutboundFlush);
        int published;
        try
        {
            lock (Window.Gate)
            {
                if (_isStopping || !ReferenceEquals(_active, link))
                {
                    Window.Leave(count);
                    return 0;
                }

                published = PublishManyLocked(link, batch, start, count, pending, ref flush);
            }
        }
        finally
        {
            if (flush.IsPending)
            {
                link.Connection.Frames.FlushOutput(flush);
            }
        }

        if (published > 0)
        {
            _metrics.Published(published);
        }

        return published;
    }

    /// <summary>Makes a link the active one, after it sent everything again that still waits for an answer.</summary>
    /// <param name="link">The new link.</param>
    /// <param name="lastStoredId">The last id that the broker knows for the name of the producer.</param>
    /// <param name="cancellationToken">Stops the wait for room in the output.</param>
    public async Task ActivateAsync(
        PublisherLink link,
        ulong lastStoredId,
        CancellationToken cancellationToken)
    {
        if (_unconfirmed is not null)
        {
            var pending = Window.GetPendingKeys();
            for (var i = 0; i < pending.Count; i += RepublishChunk)
            {
                await link.Connection.Frames.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
                var flush = default(OutboundFlush);
                try
                {
                    lock (Window.Gate)
                    {
                        for (var j = i; j < Math.Min(i + RepublishChunk, pending.Count); j++)
                        {
                            if (_unconfirmed.TryGet(pending[j], out var content))
                            {
                                flush = flush.Combine(
                                    link.Connection.Frames.EnqueueCoalesced(
                                        new PublishFrame<EncodedContent>(link, pending[j], content)));
                            }
                        }
                    }
                }
                finally
                {
                    if (flush.IsPending)
                    {
                        link.Connection.Frames.FlushOutput(flush);
                    }
                }
            }
        }

        lock (Window.Gate)
        {
            if (!link.IsOpen)
            {
                throw link.Connection.Frames.CreateClosedException();
            }

            // Another producer with the same name may have published in the meantime.
            _lastId = Math.Max(_lastId, lastStoredId);
            Volatile.Write(ref _active, link);
        }
    }

    public void Deactivate(
        PublisherLink link,
        HareException reason)
    {
        var failThrough = 0UL;
        var shouldFail = false;
        lock (Window.Gate)
        {
            if (ReferenceEquals(_active, link))
            {
                Volatile.Write(ref _active, value: null);
            }

            if (_unconfirmed is null
                && Window.Count > 0)
            {
                failThrough = _lastId;
                shouldFail = true;
            }
        }

        if (shouldFail)
        {
            Window.CompleteThrough(failThrough, CreateUnknownException(reason));
            CheckDrained();
        }
    }

    public void OnConfirmed(ReadOnlySpan<byte> publishingIds)
    {
        if (_unconfirmed is not null)
        {
            RemoveUnconfirmed(publishingIds);
        }

        var confirmed = Window.CompleteBigEndian(publishingIds);
        CheckDrained();
        _metrics.Confirmed(confirmed);
    }

    public void OnRejected(
        PublisherLink link,
        ulong publishingId,
        StreamResponseCode code)
    {
        // These two say that this link cannot publish. They say nothing about the message.
        var isLinkError = code is StreamResponseCode.PublisherDoesNotExist or StreamResponseCode.StreamNotAvailable;
        if (!isLinkError
            || _unconfirmed is null)
        {
            if (_unconfirmed is not null)
            {
                lock (Window.Gate)
                {
                    _unconfirmed.Remove(publishingId);
                }
            }

            var isKnown = Window.Complete(publishingId, StreamErrors.CreateRejection(code));
            CheckDrained();
            if (isKnown)
            {
                _metrics.Rejected();
            }
        }

        if (isLinkError)
        {
            link.OnStreamUnavailable(code);
        }
    }

    /// <summary>Accepts nothing more and returns a task that finishes when every message has an answer.</summary>
    public Task StopAsync()
    {
        TaskCompletionSource drained;
        bool isEmpty;
        lock (Window.Gate)
        {
            _isStopping = true;
            drained = _drained ?? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _drained, drained);
            isEmpty = Window.Count == 0;
        }

        if (isEmpty)
        {
            drained.TrySetResult();
        }

        return drained.Task;
    }

    /// <summary>Fails everything that still waits.</summary>
    public void Fail(
        HareException reason,
        Exception closedError)
    {
        Window.Fail(CreateUnknownException(reason), closedError);
        lock (Window.Gate)
        {
            _unconfirmed?.Clear();
        }
    }

    private static bool CanWritePlainSegment<TBatch>(
        TBatch batch,
        int start,
        int count)
        where TBatch : struct, IMessageBatch
    {
        for (var i = 0; i < count; i++)
        {
            var message = batch.Get(start + i);
            if (!message.IsPlainBody
                || message.FilterValue is not null)
            {
                return false;
            }
        }

        return true;
    }

    private static void CheckFilterSupport<TContent>(
        PublisherLink link,
        TContent content)
        where TContent : struct, IPublishContent
    {
        if (!content.Supports(PublishFrameLayout.PlainVersion)
            && !link.Connection.Capabilities.SupportsFiltering)
        {
            throw new BrokerException(
                $"RabbitMQ {link.Connection.Capabilities.BrokerVersion} does not support filter values. They need version 3.13.");
        }
    }

    private static int MeasurePlainChunk<TBatch>(
        TBatch batch,
        int start,
        int count,
        int maxPayload,
        ref int written)
        where TBatch : struct, IMessageBatch
    {
        var chunkStart = written;
        var chunkPayload = 0;
        while (written < count)
        {
            var entryLength = sizeof(ulong)
                              + sizeof(uint)
                              + AmqpMessage.GetDataLength(batch.Get(start + written).BodyLength);
            if (written > chunkStart
                && chunkPayload + entryLength > maxPayload)
            {
                break;
            }

            chunkPayload += entryLength;
            written++;
        }

        return chunkPayload;
    }

    private bool TryPublishLocked<TContent>(
        PublisherLink link,
        ulong? publishingId,
        TContent content,
        PendingPublish pending,
        out OutboundFlush flush)
        where TContent : struct, IPublishContent
    {
        ulong id;
        try
        {
            CheckFilterSupport(link, content);
            id = GetNextId(_lastId, publishingId);
            Window.Add(id, pending);
        }
        catch
        {
            Window.Leave();
            throw;
        }

        try
        {
            flush = link.Connection.Frames.EnqueueCoalesced(
                new PublishFrame<TContent>(link, id, content, _unconfirmed));
        }
        catch (ConnectionClosedException)
        {
            Window.Rollback(1);
            flush = default;
            return false;
        }
        catch
        {
            Window.Rollback(1);
            throw;
        }

        _lastId = id;
        return true;
    }

    private int PublishManyLocked<TBatch>(
        PublisherLink link,
        TBatch batch,
        int start,
        int count,
        PendingPublish pending,
        ref OutboundFlush flush)
        where TBatch : struct, IMessageBatch
    {
        if (batch.IsPlainSequential(start, count))
        {
            return PublishSequentialPlainSegmentLocked(link, batch, start, count, pending, ref flush);
        }

        if (!CanWritePlainSegment(batch, start, count))
        {
            var tried = 0;
            try
            {
                while (tried < count)
                {
                    var message = batch.Get(start + tried);
                    tried++;
                    if (!TryPublishLocked(
                            link,
                            message.PublishingId,
                            new MessageContent(message),
                            pending,
                            out var itemFlush))
                    {
                        return tried - 1;
                    }

                    flush = flush.Combine(itemFlush);
                }

                return count;
            }
            finally
            {
                if (tried < count)
                {
                    Window.Leave(count - tried);
                }
            }
        }

        return PublishPlainSegmentLocked(link, batch, start, count, pending, ref flush);
    }

    private int PublishSequentialPlainSegmentLocked<TBatch>(
        PublisherLink link,
        TBatch batch,
        int start,
        int count,
        PendingPublish pending,
        ref OutboundFlush flush)
        where TBatch : struct, IMessageBatch
    {
        var maxFrameSize = link.Connection.MaxFrameSize;
        var maxPayload = maxFrameSize - PublishFrameLayout.HeaderLength;
        var written = 0;
        while (written < count)
        {
            var chunkStart = written;
            int chunkPayload;
            try
            {
                chunkPayload = batch.MeasurePlainChunk(start, count, maxFrameSize, maxPayload, ref written);
            }
            catch
            {
                Window.Leave(count - chunkStart);
                throw;
            }

            var chunkCount = written - chunkStart;
            var firstId = _lastId + 1;
            if (!WriteSequentialPlainChunkLocked(
                    link,
                    batch,
                    start + chunkStart,
                    chunkCount,
                    firstId,
                    chunkPayload,
                    count - written,
                    pending,
                    ref flush))
            {
                return chunkStart;
            }

            _lastId = firstId + (ulong)(chunkCount - 1);
        }

        return count;
    }

#pragma warning disable S107 // Zero-allocation publish hot path passes batch struct and flush state inline.
    private bool WriteSequentialPlainChunkLocked<TBatch>(
        PublisherLink link,
        TBatch batch,
        int start,
        int chunkCount,
        ulong firstId,
        int chunkPayload,
        int remainingAfterChunk,
        PendingPublish pending,
        ref OutboundFlush flush)
#pragma warning restore S107
        where TBatch : struct, IMessageBatch
    {
        try
        {
            Window.AddSequential(firstId, chunkCount, pending);
        }
        catch
        {
            Window.Leave(chunkCount + remainingAfterChunk);
            throw;
        }

        try
        {
            flush = flush.Combine(
                link.Connection.Frames.EnqueueCoalesced(
                    new PlainSequentialSegmentFrame<TBatch>(
                        link,
                        batch,
                        start,
                        chunkCount,
                        firstId,
                        chunkPayload,
                        _unconfirmed)));
            return true;
        }
        catch (ConnectionClosedException)
        {
            Window.Rollback(chunkCount);
            if (remainingAfterChunk > 0)
            {
                Window.Leave(remainingAfterChunk);
            }

            return false;
        }
        catch
        {
            Window.Rollback(chunkCount);
            if (remainingAfterChunk > 0)
            {
                Window.Leave(remainingAfterChunk);
            }

            throw;
        }
    }

    private int PublishPlainSegmentLocked<TBatch>(
        PublisherLink link,
        TBatch batch,
        int start,
        int count,
        PendingPublish pending,
        ref OutboundFlush flush)
        where TBatch : struct, IMessageBatch
    {
        var maxFrameSize = link.Connection.MaxFrameSize;
        var maxPayload = maxFrameSize - PublishFrameLayout.HeaderLength;
        var ids = count <= StackSegmentLimit ? stackalloc ulong[count] : new ulong[count];
        PreparePlainSegmentIds(batch, start, count, maxFrameSize, maxPayload, ids);

        var written = 0;
        while (written < count)
        {
            var chunkStart = written;
            var chunkPayload = MeasurePlainChunk(batch, start, count, maxPayload, ref written);
            var chunkCount = written - chunkStart;
            if (!WritePlainChunkLocked(
                    link,
                    batch,
                    start + chunkStart,
                    ids.Slice(chunkStart, chunkCount),
                    chunkPayload,
                    count - written,
                    pending,
                    ref flush))
            {
                return chunkStart;
            }

            _lastId = ids[written - 1];
        }

        return count;
    }

    private void PreparePlainSegmentIds<TBatch>(
        TBatch batch,
        int start,
        int count,
        int maxFrameSize,
        int maxPayload,
        Span<ulong> ids)
        where TBatch : struct, IMessageBatch
    {
        var lastId = _lastId;
        try
        {
            for (var i = 0; i < count; i++)
            {
                var message = batch.Get(start + i);
                var entryLength = (long)sizeof(ulong) + sizeof(uint) + AmqpMessage.GetDataLength(message.BodyLength);
                if (entryLength > maxPayload)
                {
                    throw PublishFrameLayout.CreateFrameTooLargeException(
                        PublishFrameLayout.HeaderLength + entryLength,
                        maxFrameSize);
                }

                lastId = GetNextId(lastId, message.PublishingId);
                ids[i] = lastId;
            }
        }
        catch
        {
            Window.Leave(count);
            throw;
        }
    }

#pragma warning disable S107 // Zero-allocation publish hot path passes stackalloc id span and flush state inline.
    private bool WritePlainChunkLocked<TBatch>(
        PublisherLink link,
        TBatch batch,
        int start,
        ReadOnlySpan<ulong> ids,
        int chunkPayload,
        int remainingAfterChunk,
        PendingPublish pending,
        ref OutboundFlush flush)
#pragma warning restore S107
        where TBatch : struct, IMessageBatch
    {
        var chunkCount = ids.Length;
        var added = 0;
        try
        {
            for (var i = 0; i < chunkCount; i++)
            {
                Window.Add(ids[i], pending);
                added++;
            }
        }
        catch
        {
            if (added > 0)
            {
                Window.Rollback(added);
            }

            Window.Leave(chunkCount - added + remainingAfterChunk);
            throw;
        }

        try
        {
            flush = flush.Combine(
                link.Connection.Frames.EnqueueCoalesced(
                    new PlainBatchSegmentFrame<TBatch>(link, batch, start, ids, chunkPayload, _unconfirmed)));
            return true;
        }
        catch (ConnectionClosedException)
        {
            Window.Rollback(chunkCount);
            if (remainingAfterChunk > 0)
            {
                Window.Leave(remainingAfterChunk);
            }

            return false;
        }
        catch
        {
            Window.Rollback(chunkCount);
            if (remainingAfterChunk > 0)
            {
                Window.Leave(remainingAfterChunk);
            }

            throw;
        }
    }

    private void RemoveUnconfirmed(ReadOnlySpan<byte> publishingIds)
    {
        var count = publishingIds.Length / sizeof(ulong);
        lock (Window.Gate)
        {
            for (var i = 0; i < count; i++)
            {
                _unconfirmed!.Remove(BinaryPrimitives.ReadUInt64BigEndian(publishingIds[(i * sizeof(ulong))..]));
            }
        }
    }

    private ulong GetNextId(
        ulong lastId,
        ulong? publishingId)
    {
        if (publishingId is not { } id)
        {
            return lastId + 1;
        }

        if (!_acceptsPublishingIds)
        {
            throw new ArgumentException("A publishing id needs a producer with a name.", nameof(publishingId));
        }

        return id > lastId
            ? id
            : throw new ArgumentOutOfRangeException(
                nameof(publishingId),
                id,
                "Publishing ids must increase.");
    }

    private PublishOutcomeUnknownException CreateUnknownException(HareException reason) =>
        new(
            $"The link to the stream '{_stream}' was lost before the broker confirmed the message: {reason.Message}",
            reason);

    private void CheckDrained()
    {
        if (Volatile.Read(ref _drained) is not { } drained)
        {
            return;
        }

        bool isEmpty;
        lock (Window.Gate)
        {
            isEmpty = Window.Count == 0;
        }

        if (isEmpty)
        {
            drained.TrySetResult();
        }
    }
}
