using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// The messages of one consumer between the read loop and its workers. With acknowledgement the broker limits their
/// number. Without it, the reader waits when the capacity is reached.
/// </summary>
internal sealed class DeliveryQueue
{
    private readonly Lock _gate = new();
    private readonly InboundMessageRingBuffer _messages;
    private readonly AsyncSignal? _signal;
    private readonly CreditGate? _available;
    private readonly CreditGate? _space;
    private readonly int _workerCount;
    private bool _isCompleted;
    private volatile bool _isDiscarded;

    public DeliveryQueue(
        int capacity,
        int workerCount,
        bool trackSpace)
    {
        _messages = new InboundMessageRingBuffer(Math.Min(128, Math.Max(16, capacity)));
        _workerCount = workerCount;
        if (workerCount == 1)
        {
            _signal = new AsyncSignal();
        }
        else
        {
            _available = new CreditGate(0);
        }

        if (trackSpace)
        {
            // The reader takes a place after it added a message, so the last place is what it waits for.
            _space = new CreditGate(capacity - 1);
        }
    }

    public bool IsSingleWorker => _signal is not null;

    public bool IsDiscarded => _isDiscarded;

    /// <summary>Adds a message. Returns <see langword="false"/> when the queue takes no more.</summary>
    public bool TryEnqueue(in InboundMessage message)
    {
        bool shouldSignal;
        lock (_gate)
        {
            if (_isCompleted)
            {
                return false;
            }

            shouldSignal = _messages.Count == 0;
            _messages.Enqueue(in message);
        }

        if (_signal is not null)
        {
            if (shouldSignal)
            {
                _signal.Set();
            }
        }
        else
        {
            _available!.Release();
        }

        return true;
    }

    /// <summary>
    /// Lets the reader go on although the handlers are behind. Otherwise a closing consumer would not see the answer of the
    /// broker behind the messages that are on their way.
    /// </summary>
    public void LiftLimit() => _space?.Release(int.MaxValue);

    /// <summary>Waits until another message fits.</summary>
    public ValueTask WaitForSpaceAsync() =>
        _space is null ? ValueTask.CompletedTask : _space.TakeAsync(CancellationToken.None);

    /// <summary>Frees one slot for the reader when space tracking is active.</summary>
    public void ReleaseSpace() => _space?.Release();

    /// <summary>Waits for a message or for the end. Follow it with one <see cref="TryDequeue"/>.</summary>
    public ValueTask WaitAsync() => _available!.TakeAsync(CancellationToken.None);

    /// <summary>Waits until a message arrives or the queue ends. Used only by a single worker.</summary>
    public ValueTask WaitSingleAsync() => _signal!.WaitAsync();

    /// <summary>Takes a message. Returns <see langword="false"/> when the queue has ended.</summary>
    public bool TryDequeue(out InboundMessage message)
    {
        lock (_gate)
        {
            if (!_messages.TryDequeue(out message))
            {
                return false;
            }
        }

        _space?.Release();
        return true;
    }

    /// <summary>Takes up to <paramref name="destination"/> messages. Used only by a single worker.</summary>
    public int TryDequeueBatch(
        Span<InboundMessage> destination,
        out bool isCompleted)
    {
        lock (_gate)
        {
            if (_isDiscarded)
            {
                isCompleted = true;
                return 0;
            }

            var taken = _messages.DequeueBatch(destination);
            isCompleted = _isCompleted && taken == 0;
            return taken;
        }
    }

    /// <summary>Returns unstarted messages to the front of the queue unless remaining messages were discarded.</summary>
    public bool TryReturnUnstarted(ReadOnlySpan<InboundMessage> items)
    {
        lock (_gate)
        {
            if (_isDiscarded)
            {
                return false;
            }

            for (var i = items.Length - 1; i >= 0; i--)
            {
                _messages.PushFront(in items[i]);
            }

            return true;
        }
    }

    /// <summary>Accepts nothing more. The workers end after the last message.</summary>
    /// <param name="takeRest">Whether to return the waiting messages instead of leaving them to the workers.</param>
    /// <returns>The messages that the caller has to release.</returns>
    public InboundMessage[] Complete(bool takeRest)
    {
        InboundMessage[] rest = [];
        bool isFirst;
        lock (_gate)
        {
            isFirst = !_isCompleted;
            _isCompleted = true;
            if (takeRest)
            {
                _isDiscarded = true;
                rest = _messages.DrainAll();
            }
        }

        if (_signal is not null)
        {
            if (isFirst || takeRest)
            {
                _signal.Set();
            }
        }
        else if (isFirst)
        {
            // One extra credit wakes each worker when nothing is left.
            _available!.Release(_workerCount);
        }

        if (isFirst)
        {
            _space?.Release(int.MaxValue);
        }

        return rest;
    }
}
