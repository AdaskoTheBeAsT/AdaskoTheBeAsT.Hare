using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>
/// A first-in, first-out credit counter. Taking a credit waits while none is left. Waiting is allocation free in
/// steady state, because the waiters are pooled.
/// </summary>
public sealed class CreditGate
{
    private const int MaximumPooledWaiters = 1024;

    private readonly Lock _gate;
    private long _credit;
    private int _hasCredit;
    private CreditWaiter? _head;
    private CreditWaiter? _tail;
    private CreditWaiter? _pool;
    private int _pooled;
    private Exception? _failure;

    public CreditGate(long initialCredit)
        : this(initialCredit, new Lock())
    {
    }

    internal CreditGate(
        long initialCredit,
        Lock gate)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(initialCredit);
        _gate = gate;
        _credit = initialCredit;
        _hasCredit = initialCredit > 0 ? 1 : 0;
    }

    /// <summary>Gets the credits that are free right now.</summary>
    public long Available
    {
        get
        {
            lock (_gate)
            {
                return _credit;
            }
        }
    }

    /// <summary>Gets a lock-free hint indicating whether a credit appears available with no waiters queued.</summary>
    internal bool HasCredit => Volatile.Read(ref _hasCredit) != 0;

    /// <summary>Takes one credit when one is free and nobody is waiting for it already.</summary>
    public bool TryTake()
    {
        lock (_gate)
        {
            ThrowIfFailed();
            return TakeCore(maximum: 1) > 0;
        }
    }

    /// <summary>Takes one credit, waiting for it if necessary.</summary>
    public ValueTask TakeAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled(cancellationToken);
        }

        CreditWaiter waiter;
        lock (_gate)
        {
            if (_failure is not null)
            {
                return ValueTask.FromException(_failure);
            }

            if (TakeCore(maximum: 1) > 0)
            {
                return ValueTask.CompletedTask;
            }

            waiter = RentWaiter(maximum: 1);
            Append(waiter);
            UpdateHasCredit();
        }

        return waiter.WaitAsync(cancellationToken);
    }

    /// <summary>
    /// Takes as many credits as are free, but not more than <paramref name="maximum"/>, waiting until there is at least
    /// one. A caller that needs many wakes up once for all credits of a release and not once for each.
    /// </summary>
    /// <returns>The number of credits that were taken.</returns>
    public ValueTask<int> TakeUpToAsync(
        int maximum,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximum);
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled<int>(cancellationToken);
        }

        CreditWaiter waiter;
        lock (_gate)
        {
            if (_failure is not null)
            {
                return ValueTask.FromException<int>(_failure);
            }

            if (TakeCore(maximum) is > 0 and var taken)
            {
                return new ValueTask<int>(taken);
            }

            waiter = RentWaiter(maximum);
            Append(waiter);
            UpdateHasCredit();
        }

        return waiter.WaitForCountAsync(cancellationToken);
    }

    public void Release(long count = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        var woken = ReleaseWithoutSignaling(count);
        SignalGranted(woken);
    }

    /// <summary>Fails every waiting and every later attempt to take a credit. The first failure wins.</summary>
    public void Fail(Exception reason)
    {
        ArgumentNullException.ThrowIfNull(reason);
        var woken = FailWithoutSignaling(reason);
        SignalException(woken, reason);
    }

    internal static void SignalGranted(CreditWaiter? waiter)
    {
        while (waiter is not null)
        {
            var next = waiter.Next;
            var granted = waiter.Granted;
            waiter.Next = null;
            waiter.SetResult(granted);
            waiter = next;
        }
    }

    internal static void SignalException(
        CreditWaiter? waiter,
        Exception reason)
    {
        while (waiter is not null)
        {
            var next = waiter.Next;
            waiter.Next = null;
            waiter.SetException(reason);
            waiter = next;
        }
    }

    internal int TryTakeUpTo(int maximum)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximum);
        lock (_gate)
        {
            ThrowIfFailed();
            return TakeCore(maximum);
        }
    }

    internal CreditWaiter? ReleaseWithoutSignaling(long count)
    {
        lock (_gate)
        {
            _credit += count;
            var woken = _credit > 0 && _head is not null ? GrantLocked() : null;
            UpdateHasCredit();
            return woken;
        }
    }

    internal CreditWaiter? FailWithoutSignaling(Exception reason)
    {
        lock (_gate)
        {
            if (_failure is not null)
            {
                return null;
            }

            _failure = reason;
            var woken = DetachAllLocked();
            UpdateHasCredit();
            return woken;
        }
    }

    internal void Cancel(
        CreditWaiter waiter,
        CancellationToken cancellationToken)
    {
        bool removed;
        lock (_gate)
        {
            removed = waiter.IsQueued;
            if (removed)
            {
                Remove(waiter);
                UpdateHasCredit();
            }
        }

        if (removed)
        {
            waiter.SetException(new OperationCanceledException(cancellationToken));
        }
    }

    internal void Return(CreditWaiter waiter)
    {
        lock (_gate)
        {
            if (_pooled >= MaximumPooledWaiters)
            {
                return;
            }

            _pooled++;
            waiter.Next = _pool;
            _pool = waiter;
        }
    }

    private void UpdateHasCredit() => Volatile.Write(ref _hasCredit, _credit > 0 && _head is null ? 1 : 0);

    private int TakeCore(int maximum)
    {
        if (_credit <= 0
            || _head is not null)
        {
            return 0;
        }

        var taken = (int)Math.Min(maximum, _credit);
        _credit -= taken;
        UpdateHasCredit();
        return taken;
    }

    private CreditWaiter? GrantLocked()
    {
        CreditWaiter? wokenHead = null;
        CreditWaiter? wokenTail = null;
        while (_credit > 0
               && _head is { } waiter)
        {
            var granted = (int)Math.Min(waiter.Maximum, _credit);
            _credit -= granted;
            Remove(waiter);
            waiter.Granted = granted;
            if (wokenTail is null)
            {
                wokenHead = waiter;
            }
            else
            {
                wokenTail.Next = waiter;
            }

            wokenTail = waiter;
        }

        return wokenHead;
    }

    private CreditWaiter? DetachAllLocked()
    {
        var head = _head;
        _head = null;
        _tail = null;
        for (var current = head; current is not null; current = current.Next)
        {
            current.Previous = null;
            current.IsQueued = false;
        }

        return head;
    }

    private void ThrowIfFailed()
    {
        if (_failure is not null)
        {
            throw _failure;
        }
    }

    private CreditWaiter RentWaiter(int maximum)
    {
        if (_pool is { } waiter)
        {
            _pool = waiter.Next;
            _pooled--;
            waiter.Next = null;
        }
        else
        {
            waiter = new CreditWaiter(this);
        }

        waiter.Maximum = maximum;
        return waiter;
    }

    private void Append(CreditWaiter waiter)
    {
        waiter.IsQueued = true;
        waiter.Previous = _tail;
        if (_tail is null)
        {
            _head = waiter;
        }
        else
        {
            _tail.Next = waiter;
        }

        _tail = waiter;
    }

    private void Remove(CreditWaiter waiter)
    {
        if (waiter.Previous is null)
        {
            _head = waiter.Next;
        }
        else
        {
            waiter.Previous.Next = waiter.Next;
        }

        if (waiter.Next is null)
        {
            _tail = waiter.Previous;
        }
        else
        {
            waiter.Next.Previous = waiter.Previous;
        }

        waiter.Previous = null;
        waiter.Next = null;
        waiter.IsQueued = false;
    }
}
