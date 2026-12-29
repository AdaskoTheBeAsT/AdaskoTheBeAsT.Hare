using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>Sends the messages of one channel and matches the confirms of the broker with them.</summary>
internal sealed class PublishPipeline
{
    private const int MaxBatchSegment = 128;
    private const int MaxBatchBytes = 256 * 1024;

    private readonly ChannelSession _session;
    private readonly PublishWindow? _window;
    private ulong _sequence;
    private TaskCompletionSource? _drained;
    private bool _isStopped;

    /// <summary>Creates the pipeline of a channel.</summary>
    /// <param name="session">The channel.</param>
    /// <param name="window">The unconfirmed messages, or <see langword="null"/> without publisher confirms.</param>
    public PublishPipeline(
        ChannelSession session,
        PublishWindow? window)
    {
        _session = session;
        _window = window;
    }

    public bool HasConfirms => _window is not null;

    /// <summary>Gets the pause that <c>channel.flow</c> causes.</summary>
    public PauseGate Flow { get; } = new();

    private ConnectionContext Connection => _session.Connection;

    private bool IsPaused => Connection.Blocked.IsPaused || Flow.IsPaused;

    public ValueTask PublishAsync(
        in Amqp091OutgoingMessage message,
        CancellationToken cancellationToken) =>
        TryPublish(message, cancellationToken, out var completion)
            ? completion
            : PublishSlowAsync(message, cancellationToken);

    /// <summary>Sends the messages in order and waits for the answers to all of them.</summary>
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask PublishAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken)
    {
        if (messages.IsEmpty)
        {
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var pending = _window is null ? null : PendingPublish.Rent(messages.Length);
        var sent = 0;
        try
        {
            while (sent < messages.Length)
            {
                var count = CountSegment(messages.Span[sent..]);
                if (_window is not null)
                {
                    count = await _window.EnterManyAsync(count, cancellationToken).ConfigureAwait(false);
                }

                await WaitForOutputAsync(cancellationToken, _window is null ? 0 : count).ConfigureAwait(false);
                WriteBatch(messages.Span.Slice(sent, count), pending);
                sent += count;
            }
        }
        catch (Exception exception)
        {
            pending?.Discard();
            if (sent > 0
                && exception is ConnectionClosedException)
            {
                ThrowInterrupted(exception);
            }

            throw;
        }

        if (pending is not null)
        {
            await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Sends a message if that is possible without waiting. If it throws, the message was not sent.
    /// </summary>
    /// <param name="message">The message.</param>
    /// <param name="cancellationToken">Stops the waiting for the confirm.</param>
    /// <param name="completion">Finishes with the answer of the broker.</param>
    /// <returns><see langword="false"/> when the message must wait and was not sent.</returns>
    public bool TryPublish(
        in Amqp091OutgoingMessage message,
        CancellationToken cancellationToken,
        out ValueTask completion)
    {
        completion = default;
        if (cancellationToken.IsCancellationRequested)
        {
            completion = ValueTask.FromCanceled(cancellationToken);
            return true;
        }

        if (IsPaused
            || !Connection.Frames.HasCapacity
            || _window?.TryEnter() == false)
        {
            return false;
        }

        if (_window is null)
        {
            Write(message, pending: null);
            return true;
        }

        var pending = PendingPublish.Rent();
        try
        {
            Write(message, pending);
        }
        catch
        {
            pending.Discard();
            throw;
        }

        completion = pending.WaitAsync(cancellationToken);
        return true;
    }

    /// <summary>Handles an ack or a nack. The caller holds the gate of the channel.</summary>
    public void OnAnswer(
        ulong sequence,
        bool multiple,
        bool isAccepted)
    {
        if (_window is null
            || sequence > _sequence
            || (sequence == 0 && !multiple))
        {
            throw new HareProtocolException("The broker confirmed a message that was not published.");
        }

        var failure = isAccepted
            ? null
            : new PublishRejectedException("The broker could not accept the message (basic.nack).");
        var last = sequence == 0 ? _sequence : sequence;
        var count = multiple
            ? _window.CompleteThrough(last, failure)
            : Convert.ToInt32(_window.Complete(sequence, failure));

        // The answer to a returned message finds nothing, because the return has completed the publish.
        if (count > 0)
        {
            if (isAccepted)
            {
                Connection.Metrics.Confirmed(count);
            }
            else
            {
                Connection.Metrics.Rejected(count);
            }
        }

        SignalDrained();
    }

    /// <summary>Handles a returned message. The caller holds the gate of the channel.</summary>
    public void OnReturned(
        ulong sequence,
        Amqp091MessageReturnedException error)
    {
        if (_window is not null
            && sequence != 0
            && _window.Complete(sequence, error))
        {
            Connection.Metrics.Rejected();
            SignalDrained();
            return;
        }

        Amqp091Log.MessageReturned(Connection.Logger, error.Exchange, error.RoutingKey, error.Message);
    }

    /// <summary>Refuses new messages and waits for the open confirms for a limited time.</summary>
#pragma warning disable VSTHRD202 // Awaiting is required for ConfigureAwaitOptions.SuppressThrowing.
    public async Task DrainAsync(TimeSpan timeout)
#pragma warning restore VSTHRD202
    {
        Task drained;
        lock (_session.Gate)
        {
            _isStopped = true;
            if (_window is null
                || _window.Count == 0
                || !_session.IsOpen)
            {
                return;
            }

            _drained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            drained = _drained.Task;
        }

        await drained.WaitAsync(timeout, Connection.TimeProvider)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    /// <summary>Fails everything that is pending. The caller holds the gate of the channel.</summary>
    public void OnChannelEnded(
        HareException pendingFailure,
        HareException entryFailure)
    {
        _window?.Fail(pendingFailure, entryFailure);
        _drained?.TrySetResult();
        Flow.Release();
    }

    /// <summary>Reports a batch that was sent only in part when the channel ended.</summary>
    [DoesNotReturn]
    private static void ThrowInterrupted(Exception exception)
    {
        if (exception.InnerException is Amqp091BrokerException error)
        {
            ExceptionDispatchInfo.Throw(error);
        }

        throw new PublishOutcomeUnknownException(
            "The channel was closed after a part of the batch was sent.",
            exception);
    }

    private static int CountSegment(ReadOnlySpan<Amqp091OutgoingMessage> remaining)
    {
        var limit = Math.Min(remaining.Length, MaxBatchSegment);
        var bytes = 0;
        var count = 0;
        while (count < limit)
        {
            var next = bytes + remaining[count].Body.Length + 64;
            if (count > 0
                && next > MaxBatchBytes)
            {
                break;
            }

            bytes = next;
            count++;
        }

        return count;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishSlowAsync(
        Amqp091OutgoingMessage message,
        CancellationToken cancellationToken)
    {
        if (_window is null)
        {
            await WaitForOutputAsync(cancellationToken).ConfigureAwait(false);
            Write(message, pending: null);
            return;
        }

        await _window.EnterAsync(cancellationToken).ConfigureAwait(false);
        await WaitForOutputAsync(cancellationToken).ConfigureAwait(false);
        var pending = PendingPublish.Rent();
        try
        {
            Write(message, pending);
        }
        catch
        {
            pending.Discard();
            throw;
        }

        await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Waits until the broker and the output accept messages. A failure gives the places in the window back.</summary>
    private ValueTask WaitForOutputAsync(
        CancellationToken cancellationToken,
        int permits = 1) =>
        !IsPaused && Connection.Frames.HasCapacity
            ? ValueTask.CompletedTask
            : WaitForOutputSlowAsync(permits, cancellationToken);

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask WaitForOutputSlowAsync(
        int permits,
        CancellationToken cancellationToken)
    {
        try
        {
            while (IsPaused)
            {
                await Connection.Blocked.WaitAsync(cancellationToken).ConfigureAwait(false);
                await Flow.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            await Connection.Frames.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            if (permits > 0)
            {
                _window?.Leave(permits);
            }

            throw;
        }
    }

    /// <summary>
    /// Writes a message whose place in the window was taken. If it throws, nothing was written and the place is free.
    /// </summary>
    private void Write(
        in Amqp091OutgoingMessage message,
        PendingPublish? pending)
    {
        OutboundFlush flush;
        lock (_session.Gate)
        {
            var sequence = 0UL;
            var isAdded = false;
            try
            {
                ThrowIfCannotPublish();
                if (_window is not null
                    && pending is not null)
                {
                    sequence = _sequence + 1;
                    _window.Add(sequence, pending);
                    isAdded = true;
                }

                flush = Connection.Frames.Enqueue(
                    new PublishFrame(
                        _session.Number,
                        message,
                        message.Mandatory ? sequence : 0,
                        Connection.MaxFrameSize));
                _sequence = sequence;
            }
            catch
            {
                if (isAdded)
                {
                    _window!.Rollback(1);
                }
                else
                {
                    _window?.Leave();
                }

                throw;
            }
        }

        Connection.Frames.FlushOutput(flush);
        Connection.Metrics.Published();
    }

    /// <summary>
    /// Writes a slice of messages whose places in the window were taken. If it throws, nothing was written and every
    /// place is free.
    /// </summary>
    private void WriteBatch(
        ReadOnlySpan<Amqp091OutgoingMessage> batch,
        PendingPublish? pending)
    {
        OutboundFlush flush;
        lock (_session.Gate)
        {
            var firstSequence = 0UL;
            var added = 0;
            try
            {
                ThrowIfCannotPublish();
                if (_window is not null
                    && pending is not null)
                {
                    firstSequence = _sequence + 1;
                    for (var i = 0; i < batch.Length; i++)
                    {
                        _window.Add(firstSequence + (ulong)i, pending);
                        added++;
                    }
                }

                flush = Connection.Frames.Enqueue(
                    new PublishBatchFrame(_session.Number, batch, firstSequence, Connection.MaxFrameSize));
                if (added > 0)
                {
                    _sequence = firstSequence + (ulong)(added - 1);
                }
            }
            catch
            {
                RollbackBatch(batch.Length, added);
                throw;
            }
        }

        Connection.Frames.FlushOutput(flush);
        Connection.Metrics.Published(batch.Length);
    }

    private void ThrowIfCannotPublish()
    {
        _session.ThrowIfClosed();
        if (_isStopped)
        {
            throw new ConnectionClosedException("The channel is closing.")
            {
                IsClientInitiated = true,
            };
        }
    }

    private void RollbackBatch(
        int total,
        int added)
    {
        if (added > 0)
        {
            _window!.Rollback(added);
        }

        var unadded = total - added;
        if (unadded > 0)
        {
            _window?.Leave(unadded);
        }
    }

    private void SignalDrained()
    {
        if (_drained is not null
            && _window is { Count: 0 })
        {
            _drained.TrySetResult();
        }
    }
}
