using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>
/// The output side of a connection: callers encode frames into one buffer while the write loop sends the other one.
/// </summary>
public sealed class OutboundQueue : IDisposable
{
    private const int InitialCapacity = 16 * 1024;
    private const int MinimumRetainLimit = 256 * 1024;
    private const int MaximumRetainLimit = 8 * 1024 * 1024;
    private const int MaximumPooledWaiters = 2048;
    private const int WriterIdle = 0;
    private const int WriterLoop = 1;
    private const int WriterCaller = 2;
    private const int WriterHandoff = 3;
    private const int WriterNotStarted = 4;

    private readonly Lock _gate = new();
    private readonly AsyncSignal _signal = new();
    private readonly int _highWaterMark;
    private readonly int _retainLimit;
    private PooledBufferWriter _filling = new(InitialCapacity, pool: null);
    private PooledBufferWriter _flushing = new(InitialCapacity, pool: null);
    private OutboundCapacityWaiter? _waiterHead;
    private OutboundCapacityWaiter? _waiterTail;
    private OutboundCapacityWaiter? _waiterPool;
    private ValueTask<int> _handoffWrite;
    private ReadOnlyMemory<byte> _handoffRemaining;
    private int _pooledWaiters;
    private object? _lastSource;
    private int _lastFrameStart;
    private int _queuedBytes;
    private int _hasCapacity = 1;
    private int _writerState = WriterNotStarted;
    private int _isWriterIdle;
    private bool _completed;
    private bool _disposed;

    public OutboundQueue(int highWaterMark)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(highWaterMark);
        _highWaterMark = highWaterMark;

        // A write that starts just below the high-water mark pushes the power-of-two buffer past it; keep up to 4x
        // while the connection is open so steady bursts do not thrash allocations on every flush.
        _retainLimit = (int)Math.Clamp((long)highWaterMark * 4, MinimumRetainLimit, MaximumRetainLimit);
    }

    /// <summary>Gets a value indicating whether nothing waits to be sent.</summary>
    public bool IsEmpty => Volatile.Read(ref _queuedBytes) == 0;

    /// <summary>
    /// Gets a value indicating whether less than the high-water mark is queued. It is also <see langword="true"/> when
    /// the output is closed, because then there is nothing to wait for.
    /// </summary>
    public bool HasCapacity => Volatile.Read(ref _hasCapacity) != 0;

    /// <summary>Gets a lock-free hint indicating whether no write loop or caller is currently writing.</summary>
    internal bool IsWriterIdle => Volatile.Read(ref _isWriterIdle) != 0;

    /// <summary>Encodes a frame. Returns <see langword="false"/> when the output is closed.</summary>
    public bool TryWrite<TFrame>(scoped TFrame frame)
        where TFrame : IOutboundFrame, allows ref struct
    {
        if (!TryEnqueue(frame, out var flush))
        {
            return false;
        }

        if (flush.ShouldSignal)
        {
            _signal.Set();
        }

        return true;
    }

    /// <summary>
    /// Encodes a frame without signaling the write loop yet. Returns <see langword="false"/> when the output is closed.
    /// </summary>
    public bool TryEnqueue<TFrame>(
        scoped TFrame frame,
        out OutboundFlush flush)
        where TFrame : IOutboundFrame, allows ref struct
    {
        lock (_gate)
        {
            if (_completed)
            {
                flush = default;
                return false;
            }

            _lastSource = null;
            var shouldSignal = Append(frame);
            UpdateState();
            flush = new OutboundFlush(shouldSignal, _filling.WrittenCount);
            return true;
        }
    }

    /// <summary>
    /// Encodes a frame, or adds its content to the last unsent frame when that has the same source. Returns
    /// <see langword="false"/> when the output is closed.
    /// </summary>
    public bool TryWriteCoalesced<TFrame>(scoped TFrame frame)
        where TFrame : ICoalescingFrame, allows ref struct
    {
        if (!TryEnqueueCoalesced(frame, out var flush))
        {
            return false;
        }

        if (flush.ShouldSignal)
        {
            _signal.Set();
        }

        return true;
    }

    /// <summary>
    /// Encodes a frame, or adds its content to the last unsent frame when that has the same source, without signaling
    /// the write loop yet. Returns <see langword="false"/> when the output is closed.
    /// </summary>
    public bool TryEnqueueCoalesced<TFrame>(
        scoped TFrame frame,
        out OutboundFlush flush)
        where TFrame : ICoalescingFrame, allows ref struct
    {
        lock (_gate)
        {
            if (_completed)
            {
                flush = default;
                return false;
            }

            var source = frame.Source;
            var length = _filling.WrittenCount;
            if (ReferenceEquals(source, _lastSource))
            {
                try
                {
                    if (frame.TryAppend(_filling, _lastFrameStart))
                    {
                        UpdateState();
                        flush = new OutboundFlush(ShouldSignal: false, _filling.WrittenCount);
                        return true;
                    }
                }
                catch
                {
                    _filling.Truncate(length);
                    throw;
                }
            }

            _lastSource = null;
            var shouldSignal = Append(frame);
            _lastSource = source;
            _lastFrameStart = length;
            UpdateState();
            flush = new OutboundFlush(shouldSignal, _filling.WrittenCount);
            return true;
        }
    }

    /// <summary>Encodes a frame and closes the output in one step, so nothing can follow it.</summary>
    public bool TryWriteLast<TFrame>(scoped TFrame frame)
        where TFrame : IOutboundFrame, allows ref struct
    {
        OutboundCapacityWaiter? waiters;
        lock (_gate)
        {
            if (_completed)
            {
                return false;
            }

            _lastSource = null;
            _ = Append(frame);
            _completed = true;
            UpdateState();
            waiters = DetachAllWaiters();
        }

        SignalAll(waiters);
        _signal.Set();
        return true;
    }

    /// <summary>Waits until <see cref="HasCapacity"/> is <see langword="true"/>.</summary>
    public ValueTask WaitForCapacityAsync(CancellationToken cancellationToken) =>
        HasCapacity ? ValueTask.CompletedTask : WaitForCapacitySlowAsync(cancellationToken);

    /// <summary>Accepts no more frames. What is already queued is still sent.</summary>
    public void Complete()
    {
        OutboundCapacityWaiter? waiters;
        lock (_gate)
        {
            _completed = true;
            UpdateState();
            waiters = DetachAllWaiters();
        }

        SignalAll(waiters);
        _signal.Set();
    }

    /// <summary>Accepts no more frames and drops what is queued.</summary>
    public void Fail()
    {
        OutboundCapacityWaiter? waiters;
        lock (_gate)
        {
            _completed = true;
            _lastSource = null;
            if (!_disposed)
            {
                _filling.Truncate(0);
            }

            UpdateState();
            waiters = DetachAllWaiters();
        }

        SignalAll(waiters);
        _signal.Set();
    }

    public void Dispose()
    {
        OutboundCapacityWaiter? waiters;
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _completed = true;
            UpdateState();
            waiters = DetachAllWaiters();
            _filling.Dispose();
            _flushing.Dispose();
        }

        SignalAll(waiters);
    }

    /// <summary>Wakes the write loop.</summary>
    internal void Signal() => _signal.Set();

    /// <summary>
    /// Claims exclusive writer ownership for a caller thread when the write loop is idle and at least
    /// <paramref name="minimumBytes"/> are queued.
    /// </summary>
    internal bool TryStartDirectWrite(
        int minimumBytes,
        out ReadOnlyMemory<byte> pending)
    {
        OutboundCapacityWaiter? waiter = null;
        bool started;
        lock (_gate)
        {
            if (_writerState == WriterIdle
                && !_completed
                && _filling.WrittenCount >= minimumBytes)
            {
                pending = SwapBuffersLocked(WriterCaller, out waiter);
                started = true;
            }
            else
            {
                pending = default;
                started = false;
            }
        }

        waiter?.SetResult();
        return started;
    }

    /// <summary>
    /// Finishes one caller direct-write pass, either taking the newly queued bytes for another pass or releasing
    /// writer ownership back to idle or to the write loop.
    /// </summary>
    internal bool TryContinueOrCompleteDirectWrite(
        bool allowContinue,
        out ReadOnlyMemory<byte> next)
    {
        OutboundCapacityWaiter? waiter = null;
        bool continued;
        bool shouldSignal;
        lock (_gate)
        {
            _flushing.Reset(_retainLimit);
            if (_filling.WrittenCount > 0
                && allowContinue
                && !_completed)
            {
                next = SwapBuffersLocked(WriterCaller, out waiter);
                continued = true;
                shouldSignal = false;
            }
            else
            {
                next = default;
                continued = false;
                shouldSignal = _filling.WrittenCount > 0 || _completed;
                SetWriterState(shouldSignal ? WriterLoop : WriterIdle);
            }
        }

        waiter?.SetResult();
        if (shouldSignal)
        {
            _signal.Set();
        }

        return continued;
    }

    /// <summary>Hands an incomplete or faulted direct write over to the write loop.</summary>
    internal void HandoffDirectWrite(
        ValueTask<int> write,
        ReadOnlyMemory<byte> remaining)
    {
        lock (_gate)
        {
            _handoffWrite = write;
            _handoffRemaining = remaining;
            SetWriterState(WriterHandoff);
        }

        _signal.Set();
    }

    /// <summary>Releases direct-write ownership after a synchronous transport failure and closes the queue.</summary>
    internal void FailDirectWrite()
    {
        OutboundCapacityWaiter? waiters;
        lock (_gate)
        {
            _completed = true;
            _lastSource = null;
            if (!_disposed)
            {
                _flushing.Reset(_retainLimit);
                _filling.Truncate(0);
            }

            SetWriterState(WriterLoop);
            UpdateState();
            waiters = DetachAllWaiters();
        }

        SignalAll(waiters);
        _signal.Set();
    }

    /// <summary>
    /// Takes everything that is queued. The memory stays valid until the next call. Used only by the write loop.
    /// </summary>
    /// <returns><see langword="false"/> when the output is closed and everything was taken.</returns>
    internal bool TryTake(out ReadOnlyMemory<byte> pending) => TryTakeForLoop(out pending, out _, out _);

    /// <summary>
    /// Takes either an in-flight direct write handed off by a caller or the next queued buffer. Used only by the write
    /// loop.
    /// </summary>
    internal bool TryTakeForLoop(
        out ReadOnlyMemory<byte> pending,
        out ValueTask<int> handoffWrite,
        out bool hasHandoff)
    {
        OutboundCapacityWaiter? next = null;
        bool result;
        lock (_gate)
        {
            if (_writerState == WriterCaller)
            {
                pending = default;
                handoffWrite = default;
                hasHandoff = false;
                return true;
            }

            if (_writerState == WriterHandoff)
            {
                pending = _handoffRemaining;
                handoffWrite = _handoffWrite;
                _handoffRemaining = default;
                _handoffWrite = default;
                hasHandoff = true;
                SetWriterState(WriterLoop);
                return true;
            }

            handoffWrite = default;
            hasHandoff = false;
            result = TakeQueuedForLoopLocked(out pending, out next);
        }

        next?.SetResult();
        return result;
    }

    /// <summary>Waits until something was queued or the output was closed. Used only by the write loop.</summary>
    internal ValueTask WaitForDataAsync() => _signal.WaitAsync();

    internal void CancelWaiter(
        OutboundCapacityWaiter waiter,
        CancellationToken cancellationToken)
    {
        bool removed;
        lock (_gate)
        {
            removed = waiter.IsQueued;
            if (removed)
            {
                RemoveWaiter(waiter);
            }
        }

        if (removed)
        {
            waiter.SetCanceled(cancellationToken);
        }
    }

    internal void ReturnWaiter(
        OutboundCapacityWaiter waiter,
        bool wakeNext)
    {
        OutboundCapacityWaiter? next = null;
        lock (_gate)
        {
            if (_pooledWaiters < MaximumPooledWaiters)
            {
                _pooledWaiters++;
                waiter.Next = _waiterPool;
                _waiterPool = waiter;
            }

            // Pass the baton one waiter at a time while capacity remains, so a burst of large entries cannot stampede
            // past the high-water mark before earlier waiters finish encoding.
            if (wakeNext && HasCapacityCore())
            {
                next = DequeueWaiter();
            }
        }

        next?.SetResult();
    }

    private static void SignalAll(OutboundCapacityWaiter? waiter)
    {
        while (waiter is not null)
        {
            var next = waiter.Next;
            waiter.Next = null;
            waiter.SetResult();
            waiter = next;
        }
    }

    private bool Append<TFrame>(scoped TFrame frame)
        where TFrame : IOutboundFrame, allows ref struct
    {
        var length = _filling.WrittenCount;
        try
        {
            frame.Write(_filling);
        }
        catch
        {
            _filling.Truncate(length);
            throw;
        }

        // An active writer (loop, caller direct write, or handoff) always checks _filling before going idle.
        return length == 0
               && _filling.WrittenCount > 0
               && _writerState is WriterIdle or WriterNotStarted;
    }

    private bool TakeQueuedForLoopLocked(
        out ReadOnlyMemory<byte> pending,
        out OutboundCapacityWaiter? next)
    {
        if (_writerState == WriterLoop)
        {
            _flushing.Reset(_retainLimit);
        }

        if (_filling.WrittenCount == 0)
        {
            pending = default;
            next = null;
            if (_completed)
            {
                SetWriterState(WriterLoop);
                return false;
            }

            SetWriterState(WriterIdle);
            return true;
        }

        pending = SwapBuffersLocked(WriterLoop, out next);
        return true;
    }

    private ReadOnlyMemory<byte> SwapBuffersLocked(
        int writerState,
        out OutboundCapacityWaiter? next)
    {
        (_filling, _flushing) = (_flushing, _filling);
        _lastSource = null;
        SetWriterState(writerState);
        UpdateState();
        next = DequeueWaiter();
        return _flushing.WrittenMemory;
    }

    private void SetWriterState(int state)
    {
        _writerState = state;
        Volatile.Write(ref _isWriterIdle, state == WriterIdle ? 1 : 0);
    }

    private bool HasCapacityCore() => _completed || _filling.WrittenCount < _highWaterMark;

    private void UpdateState()
    {
        var queued = _disposed ? 0 : _filling.WrittenCount;
        Volatile.Write(ref _queuedBytes, queued);
        Volatile.Write(ref _hasCapacity, _completed || queued < _highWaterMark ? 1 : 0);
    }

    private ValueTask WaitForCapacitySlowAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        OutboundCapacityWaiter waiter;
        short token;
        lock (_gate)
        {
            if (HasCapacityCore())
            {
                return ValueTask.CompletedTask;
            }

            waiter = RentWaiter();
            token = waiter.Prepare();
            EnqueueWaiter(waiter);
        }

        return waiter.WaitAsync(token, cancellationToken);
    }

    private OutboundCapacityWaiter RentWaiter()
    {
        if (_waiterPool is { } waiter)
        {
            _waiterPool = waiter.Next;
            _pooledWaiters--;
            waiter.Next = null;
            return waiter;
        }

        return new OutboundCapacityWaiter(this);
    }

    private void EnqueueWaiter(OutboundCapacityWaiter waiter)
    {
        waiter.IsQueued = true;
        waiter.Previous = _waiterTail;
        if (_waiterTail is null)
        {
            _waiterHead = waiter;
        }
        else
        {
            _waiterTail.Next = waiter;
        }

        _waiterTail = waiter;
    }

    private OutboundCapacityWaiter? DequeueWaiter()
    {
        if (_waiterHead is not { } waiter)
        {
            return null;
        }

        RemoveWaiter(waiter);
        return waiter;
    }

    private void RemoveWaiter(OutboundCapacityWaiter waiter)
    {
        if (waiter.Previous is null)
        {
            _waiterHead = waiter.Next;
        }
        else
        {
            waiter.Previous.Next = waiter.Next;
        }

        if (waiter.Next is null)
        {
            _waiterTail = waiter.Previous;
        }
        else
        {
            waiter.Next.Previous = waiter.Previous;
        }

        waiter.Previous = null;
        waiter.Next = null;
        waiter.IsQueued = false;
    }

    private OutboundCapacityWaiter? DetachAllWaiters()
    {
        var head = _waiterHead;
        _waiterHead = null;
        _waiterTail = null;
        for (var current = head; current is not null; current = current.Next)
        {
            current.Previous = null;
            current.IsQueued = false;
        }

        return head;
    }
}
