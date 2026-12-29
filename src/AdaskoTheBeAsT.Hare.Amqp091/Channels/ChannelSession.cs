using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// The protocol side of one channel: its state, the order of requests and replies, and the close exchange. One lock
/// covers the state and every write, so nothing is sent after a close frame.
/// </summary>
internal sealed class ChannelSession
{
    private readonly RequestQueue _requests = new();
    private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ChannelState _state;
    private HareException? _closeReason;
    private int _needsOutstandingCheck;

    public ChannelSession(
        ConnectionContext connection,
        ushort number,
        Amqp091ChannelOptions options)
    {
        Connection = connection;
        Number = number;
        var window = options.PublisherConfirms ? new PublishWindow(options.MaxUnconfirmed) : null;
        Gate = window?.Gate ?? new Lock();
        Publishes = new PublishPipeline(this, window);
        Deliveries = new DeliveryRouter(this);
    }

    public ConnectionContext Connection { get; }

    public ushort Number { get; }

    /// <summary>Gets the lock of the channel. The members that need it say so.</summary>
    public Lock Gate { get; }

    public PublishPipeline Publishes { get; }

    public DeliveryRouter Deliveries { get; }

    /// <summary>Gets a task that finishes when the channel can no longer be used.</summary>
    public Task Ended => _ended.Task;

    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    public bool IsOpen => CloseReason is null;

    /// <summary>
    /// Gets a value indicating whether recovery or explicit settlement occurred, so workers must check
    /// <see cref="SettlementTracker.IsOutstanding"/> before invoking a handler.
    /// </summary>
    public bool NeedsOutstandingCheck => Volatile.Read(ref _needsOutstandingCheck) != 0;

    public void MarkExternalSettlement() => Volatile.Write(ref _needsOutstandingCheck, 1);

    /// <summary>Throws when the channel is closed. The caller holds <see cref="Gate"/> and writes next.</summary>
    public void ThrowIfClosed()
    {
        if (_closeReason is { } reason)
        {
            throw CreateClosedException(reason);
        }
    }

    /// <summary>Sends a request and waits for its reply.</summary>
    public Task<TResult> CallAsync<TResult>(
        PendingRequest<TResult> request,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (Gate)
        {
            Send(request);
        }

        return WaitAsync(request, cancellationToken);
    }

    public Task CallAsync(
        MethodCall call,
        CancellationToken cancellationToken) =>
        CallAsync(new PendingRequest<bool>(call, static (ref _) => true), cancellationToken);

    /// <summary>Sends a request without waiting. The caller holds <see cref="Gate"/>.</summary>
    public void Send(PendingRequest request)
    {
        ThrowIfClosed();
        Connection.Frames.Write(new MethodFrame(Number, request.Call, Connection.MaxFrameSize));
        _requests.Enqueue(request);
    }

    public Task<TResult> WaitAsync<TResult>(
        PendingRequest<TResult> request,
        CancellationToken cancellationToken) =>
        request.WaitAsync(Connection.Options.RequestTimeout, Connection.TimeProvider, cancellationToken);

    /// <summary>Returns the request that a reply belongs to. The caller holds <see cref="Gate"/>.</summary>
    public PendingRequest PeekRequest(uint reply) => _requests.Peek(reply);

    /// <summary>Takes the request that a reply belongs to. The caller holds <see cref="Gate"/>.</summary>
    public PendingRequest TakeRequest(uint reply) => _requests.Dequeue(reply);

    /// <summary>Settles a delivery, or all up to it, and throws when that is not possible.</summary>
    public void Settle(
        uint method,
        ulong deliveryTag,
        bool multiple,
        bool requeue)
    {
        lock (Gate)
        {
            ThrowIfClosed();
            MarkExternalSettlement();
            Deliveries.Settlements.Settle(deliveryTag, multiple);
            Connection.Frames.Write(new SettleFrame(Number, method, deliveryTag, multiple, requeue));
        }
    }

    /// <summary>
    /// Settles one delivery on behalf of the client. It does nothing when the application did it already, or when the
    /// channel is closed and the broker has the message back.
    /// </summary>
    public void TrySettle(
        uint method,
        ulong deliveryTag,
        bool requeue)
    {
        lock (Gate)
        {
            if (_state == ChannelState.Open
                && Deliveries.Settlements.TrySettle(deliveryTag))
            {
                Connection.Frames.TryWrite(new SettleFrame(Number, method, deliveryTag, multiple: false, requeue));
            }
        }
    }

    /// <summary>Acknowledges a batch of deliveries under one channel lock and one output write.</summary>
    public void TryAckBatch(ReadOnlySpan<ulong> deliveryTags)
    {
        if (deliveryTags.IsEmpty)
        {
            return;
        }

        Span<ulong> settled = stackalloc ulong[Math.Min(deliveryTags.Length, 64)];
        var offset = 0;
        while (offset < deliveryTags.Length)
        {
            var chunk = deliveryTags.Slice(offset, Math.Min(settled.Length, deliveryTags.Length - offset));
            lock (Gate)
            {
                if (_state != ChannelState.Open)
                {
                    return;
                }

                var count = 0;
                for (var i = 0; i < chunk.Length; i++)
                {
                    var tag = chunk[i];
                    if (Deliveries.Settlements.TrySettle(tag))
                    {
                        settled[count++] = tag;
                    }
                }

                if (count > 0)
                {
                    Connection.Frames.TryWrite(new SettleBatchFrame(Number, settled[..count]));
                }
            }

            offset += chunk.Length;
        }
    }

    public ValueTask OnFrameAsync(
        byte type,
        ReceivedFrame frame)
    {
        lock (Gate)
        {
            if (type == FrameTypes.Method)
            {
                OnMethod(frame.Span[FrameTypes.HeaderSize..^1]);
                return ValueTask.CompletedTask;
            }

            return _state == ChannelState.Open ? Deliveries.OnContentAsync(type, frame) : ValueTask.CompletedTask;
        }
    }

    public void OnConnectionLost(HareException reason)
    {
        lock (Gate)
        {
            if (_state == ChannelState.Open)
            {
                var closed = Connection.Frames.CreateClosedException();
                End(
                    ChannelState.Closed,
                    reason,
                    new PublishOutcomeUnknownException(
                        "The connection was lost before the broker confirmed the message.",
                        reason),
                    request => reason is Amqp091BrokerException error && error.IsCausedBy(request.Call.Method)
                        ? error
                        : closed);
            }

            _state = ChannelState.Closed;
        }

        _released.TrySetResult();
    }

    /// <summary>Closes the channel and waits for the answer of the broker for a limited time.</summary>
    public async Task CloseAsync(TimeSpan timeout)
    {
        lock (Gate)
        {
            if (_state == ChannelState.Open)
            {
                Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.Close(), Connection.MaxFrameSize));
                var reason = new ConnectionClosedException("The channel was closed by this client.")
                {
                    IsClientInitiated = true,
                };
                End(
                    ChannelState.Closing,
                    reason,
                    new PublishOutcomeUnknownException(
                        "The channel was closed before the broker confirmed the message.",
                        reason),
                    _ => reason);
            }
        }

        await _released.Task.WaitAsync(timeout, Connection.TimeProvider)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!_released.Task.IsCompleted)
        {
            Amqp091Log.ChannelCloseUnconfirmed(Connection.Logger, Number);
        }
    }

    private static ConnectionClosedException CreateClosedException(HareException reason) =>
        new($"The channel is closed: {reason.Message}", reason)
        {
            IsClientInitiated = reason is ConnectionClosedException { IsClientInitiated: true },
        };

    private void OnMethod(ReadOnlySpan<byte> payload)
    {
        var reader = new WireReader(payload);
        var method = reader.ReadUInt32();
        switch (_state)
        {
            case ChannelState.Open:
                OnOpenMethod(method, ref reader);
                break;
            case ChannelState.Closing when method == MethodIds.ChannelClose:
                // Both sides closed at the same time. Each answers the other, and the number is free after both answers.
                Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.CloseOk(), Connection.MaxFrameSize));
                break;
            case ChannelState.Closing when method == MethodIds.ChannelCloseOk:
                Release();
                break;
            default:
                // The rest was sent before the broker saw the close.
                break;
        }
    }

    private void OnOpenMethod(
        uint method,
        ref WireReader reader)
    {
        if (Deliveries.ExpectsContent)
        {
            throw new HareProtocolException(
                $"The broker sent method {MethodIds.Describe(method)} in the middle of a message.");
        }

        switch (method)
        {
            case MethodIds.BasicDeliver or MethodIds.BasicGetOk or MethodIds.BasicReturn:
                Deliveries.OnContentMethod(method, ref reader);
                break;
            case MethodIds.BasicAck:
                Publishes.OnAnswer(reader.ReadUInt64(), multiple: reader.ReadBit(), isAccepted: true);
                break;
            case MethodIds.BasicNack:
                Publishes.OnAnswer(reader.ReadUInt64(), multiple: reader.ReadBit(), isAccepted: false);
                break;
            case MethodIds.BasicCancel:
                Deliveries.OnCanceledByBroker(reader.ReadShortString(), noWait: reader.ReadBit());
                break;
            case MethodIds.ChannelFlow:
                OnFlow(reader.ReadBit());
                break;
            case MethodIds.ChannelClose:
                OnClosedByBroker(BrokerErrors.ReadClose(ref reader, "channel"));
                break;
            default:
                _requests.Complete(method, ref reader);
                break;
        }
    }

    private void OnFlow(bool isActive)
    {
        if (isActive)
        {
            Publishes.Flow.Resume();
        }
        else
        {
            Publishes.Flow.Pause();
        }

        Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.FlowOk(isActive), Connection.MaxFrameSize));
    }

    private void OnClosedByBroker(Amqp091BrokerException error)
    {
        Amqp091Log.ChannelClosedByBroker(Connection.Logger, Number, error.Message);
        Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.CloseOk(), Connection.MaxFrameSize));
        End(ChannelState.Closed, error, error, _ => error);
        Release();
    }

    /// <summary>Fails everything that is pending. The caller holds <see cref="Gate"/>.</summary>
    private void End(
        ChannelState state,
        HareException reason,
        HareException publishFailure,
        Func<PendingRequest, Exception> createRequestError)
    {
        _state = state;
        Volatile.Write(ref _closeReason, reason);
        Publishes.OnChannelEnded(publishFailure, CreateClosedException(reason));
        Deliveries.OnChannelEnded(reason);
        _requests.FailAll(createRequestError);
        _ended.TrySetResult();
    }

    private void Release()
    {
        _state = ChannelState.Closed;
        Connection.Channels.Release(Number);
        _released.TrySetResult();
    }
}
