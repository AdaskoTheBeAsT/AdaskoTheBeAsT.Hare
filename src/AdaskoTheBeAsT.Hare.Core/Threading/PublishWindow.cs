using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>
/// The unconfirmed messages of one publisher, ordered by increasing key. A place is freed only when the broker
/// answers, so the window is a real limit even when callers stop waiting.
/// </summary>
/// <remarks>
/// The members that say so must be called while <see cref="Gate"/> is held. The publisher takes the gate, chooses
/// the key, adds the entry and writes the frame, so keys and frames have the same order.
/// </remarks>
public sealed class PublishWindow
{
    private const int SettledScratchCapacity = 1024;

    private readonly CreditGate _permits;
    private readonly PublishWindowEntry[] _ring;
    private readonly int _mask;
    private SettledPublish[]? _settledScratch;
    private int _head;
    private int _count;
    private Exception? _failure;

    public PublishWindow(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(capacity, 1 << 24);
        Capacity = capacity;
        _permits = new CreditGate(capacity, Gate);
        var size = (int)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)capacity);
        _ring = new PublishWindowEntry[size];
        _mask = size - 1;
    }

    /// <summary>Gets the lock that orders key assignment and frame writes.</summary>
    public Lock Gate { get; } = new();

    public int Capacity { get; }

    /// <summary>Gets a lock-free hint indicating whether a place appears available right now.</summary>
    public bool HasPermits => _permits.HasCredit;

    /// <summary>Gets the number of messages that wait for an answer.</summary>
    public int Count
    {
        get
        {
            lock (Gate)
            {
                return _count;
            }
        }
    }

    /// <summary>Takes a place without waiting.</summary>
    public bool TryEnter() => _permits.TryTake();

    /// <summary>Takes a place without waiting. The caller holds <see cref="Gate"/>.</summary>
    public bool TryEnterLocked() => _permits.TryTake();

    /// <summary>
    /// Takes up to <paramref name="maximum"/> places without waiting. The caller holds <see cref="Gate"/>.
    /// </summary>
    public int TryEnterManyLocked(int maximum) => _permits.TryTakeUpTo(maximum);

    /// <summary>Takes a place, waiting for one if the window is full.</summary>
    public ValueTask EnterAsync(CancellationToken cancellationToken) => _permits.TakeAsync(cancellationToken);

    /// <summary>
    /// Takes as many places as are free, but not more than <paramref name="maximum"/>, waiting until there is at least
    /// one.
    /// </summary>
    /// <returns>The number of places that were taken.</returns>
    public ValueTask<int> EnterManyAsync(
        int maximum,
        CancellationToken cancellationToken) =>
        _permits.TakeUpToAsync(maximum, cancellationToken);

    /// <summary>Gives back places that were taken and not used by <see cref="Add"/>.</summary>
    public void Leave(int count = 1) => _permits.Release(count);

    /// <summary>Adds an entry. The caller holds <see cref="Gate"/> and has taken a place for it.</summary>
    public void Add(
        ulong key,
        PendingPublish publish)
    {
        ArgumentNullException.ThrowIfNull(publish);
        if (_failure is not null)
        {
            throw _failure;
        }

        if (_count > 0
            && key <= _ring[(_head + _count - 1) & _mask].Key)
        {
            throw new InvalidOperationException("Publish keys must increase.");
        }

        if (_count >= _ring.Length)
        {
            throw new InvalidOperationException("The publish window is full.");
        }

        _ring[(_head + _count) & _mask] = new PublishWindowEntry(key, publish, publish.Generation);
        _count++;
    }

    /// <summary>
    /// Adds <paramref name="count"/> entries with consecutive keys starting at <paramref name="firstKey"/>. The caller
    /// holds <see cref="Gate"/> and has taken places for all of them.
    /// </summary>
    public void AddSequential(
        ulong firstKey,
        int count,
        PendingPublish publish)
    {
        ArgumentNullException.ThrowIfNull(publish);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        if (_failure is not null)
        {
            throw _failure;
        }

        if ((_count > 0 && firstKey <= _ring[(_head + _count - 1) & _mask].Key)
            || firstKey + (ulong)(count - 1) < firstKey)
        {
            throw new InvalidOperationException("Publish keys must increase.");
        }

        if (_count + count > _ring.Length)
        {
            throw new InvalidOperationException("The publish window is full.");
        }

        var generation = publish.Generation;
        var baseIndex = _head + _count;
        var ring = _ring;
        var mask = _mask;
        for (var i = 0; i < count; i++)
        {
            ring[(baseIndex + i) & mask] = new PublishWindowEntry(firstKey + (ulong)i, publish, generation);
        }

        _count += count;
    }

    /// <summary>
    /// Removes the newest entries again after a failed write and frees their places. The caller holds
    /// <see cref="Gate"/>.
    /// </summary>
    public void Rollback(int count)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)count, (uint)_count, nameof(count));
        for (var i = 0; i < count; i++)
        {
            _count--;
            _ring[(_head + _count) & _mask] = default;
        }

        _permits.Release(count);
    }

    /// <summary>Completes one message. Returns <see langword="false"/> when the key is not waiting.</summary>
    public bool Complete(
        ulong key,
        Exception? failure = null)
    {
        PendingPublish? publish;
        long generation;
        CreditWaiter? woken;
        lock (Gate)
        {
            var index = Find(key);
            if (index < 0
                || !TryDetachAtLocked(index, out publish, out generation))
            {
                return false;
            }

            var freed = AdvanceHeadLocked();
            woken = freed > 0 ? _permits.ReleaseWithoutSignaling(freed) : null;
        }

        CreditGate.SignalGranted(woken);
        publish.Settle(generation, failure);
        return true;
    }

    /// <summary>Completes every waiting message up to and including <paramref name="key"/>.</summary>
    /// <returns>The number of messages that were completed.</returns>
    public int CompleteThrough(
        ulong key,
        Exception? failure = null)
    {
        var scratch = RentSettledScratch();
        var totalSettled = 0;
        try
        {
            while (true)
            {
                int groups;
                CreditWaiter? woken;
                bool hasMore;
                lock (Gate)
                {
                    totalSettled += ExtractThroughLocked(key, scratch, out groups, out hasMore);
                    var freed = AdvanceHeadLocked();
                    woken = freed > 0 ? _permits.ReleaseWithoutSignaling(freed) : null;
                }

                CreditGate.SignalGranted(woken);
                SignalSettled(scratch, groups, failure);
                if (!hasMore)
                {
                    return totalSettled;
                }
            }
        }
        finally
        {
            ReturnSettledScratch(scratch);
        }
    }

    /// <summary>Completes a list of keys that arrive in one broker frame, taking the lock once.</summary>
    public int CompleteAll(
        ReadOnlySpan<ulong> keys,
        Exception? failure = null)
    {
        if (keys.IsEmpty)
        {
            return 0;
        }

        if (keys.Length == 1)
        {
            return Complete(keys[0], failure) ? 1 : 0;
        }

        var scratch = RentSettledScratch();
        var totalSettled = 0;
        var offset = 0;
        try
        {
            while (offset < keys.Length)
            {
                int groups;
                CreditWaiter? woken;
                lock (Gate)
                {
                    totalSettled += ExtractKeysLocked(keys, ref offset, scratch, out groups, out var headFreed);
                    var freed = headFreed + AdvanceHeadLocked();
                    woken = freed > 0 ? _permits.ReleaseWithoutSignaling(freed) : null;
                }

                CreditGate.SignalGranted(woken);
                SignalSettled(scratch, groups, failure);
            }

            return totalSettled;
        }
        finally
        {
            ReturnSettledScratch(scratch);
        }
    }

    /// <summary>
    /// Completes a big-endian sequence of 64-bit keys directly from a broker frame, taking the lock once per wave.
    /// </summary>
    public int CompleteBigEndian(
        ReadOnlySpan<byte> bigEndianKeys,
        Exception? failure = null)
    {
        if ((bigEndianKeys.Length & (sizeof(ulong) - 1)) != 0)
        {
            throw new ArgumentException("The key buffer must be a multiple of 8 bytes.", nameof(bigEndianKeys));
        }

        var keyCount = bigEndianKeys.Length / sizeof(ulong);
        if (keyCount == 0)
        {
            return 0;
        }

        if (keyCount == 1)
        {
            return Complete(BinaryPrimitives.ReadUInt64BigEndian(bigEndianKeys), failure) ? 1 : 0;
        }

        var scratch = RentSettledScratch();
        var totalSettled = 0;
        var offset = 0;
        try
        {
            while (offset < keyCount)
            {
                int groups;
                CreditWaiter? woken;
                lock (Gate)
                {
                    totalSettled += ExtractBigEndianKeysLocked(
                        bigEndianKeys,
                        keyCount,
                        ref offset,
                        scratch,
                        out groups,
                        out var headFreed);
                    var freed = headFreed + AdvanceHeadLocked();
                    woken = freed > 0 ? _permits.ReleaseWithoutSignaling(freed) : null;
                }

                CreditGate.SignalGranted(woken);
                SignalSettled(scratch, groups, failure);
            }

            return totalSettled;
        }
        finally
        {
            ReturnSettledScratch(scratch);
        }
    }

    /// <summary>Copies the keys that still wait for an answer, oldest first.</summary>
    public IReadOnlyList<ulong> GetPendingKeys()
    {
        lock (Gate)
        {
            var keys = new List<ulong>(_count);
            for (var i = 0; i < _count; i++)
            {
                ref readonly var entry = ref _ring[(_head + i) & _mask];
                if (entry.Publish is not null)
                {
                    keys.Add(entry.Key);
                }
            }

            return keys;
        }
    }

    /// <summary>
    /// Fails all waiting messages with <paramref name="pendingFailure"/> and all later calls with
    /// <paramref name="entryFailure"/>. The first failure wins.
    /// </summary>
    public void Fail(
        Exception pendingFailure,
        Exception entryFailure)
    {
        ArgumentNullException.ThrowIfNull(pendingFailure);
        ArgumentNullException.ThrowIfNull(entryFailure);
        var scratch = RentSettledScratch();
        var isFirstWave = true;
        try
        {
            while (true)
            {
                int groups;
                CreditWaiter? woken = null;
                bool hasMore;
                lock (Gate)
                {
                    if (isFirstWave)
                    {
                        if (_failure is not null)
                        {
                            return;
                        }

                        _failure = entryFailure;
                        woken = _permits.FailWithoutSignaling(entryFailure);
                        isFirstWave = false;
                    }

                    ExtractThroughLocked(ulong.MaxValue, scratch, out groups, out hasMore);
                    _ = AdvanceHeadLocked();
                }

                CreditGate.SignalException(woken, entryFailure);
                SignalSettled(scratch, groups, pendingFailure);
                if (!hasMore)
                {
                    return;
                }
            }
        }
        finally
        {
            ReturnSettledScratch(scratch);
        }
    }

    private static void SignalSettled(
        SettledPublish[] scratch,
        int groups,
        Exception? failure)
    {
        for (var i = 0; i < groups; i++)
        {
            ref var item = ref scratch[i];
            var publish = item.Publish;
            var generation = item.Generation;
            var count = item.Count;
            item = default;
            publish.SettleMany(generation, count, failure);
        }
    }

    private static bool TryAccumulate(
        PendingPublish publish,
        long generation,
        SettledPublish[] scratch,
        ref PendingPublish? currentPublish,
        ref long currentGeneration,
        ref int currentCount,
        ref int groups)
    {
        if (ReferenceEquals(publish, currentPublish)
            && generation == currentGeneration)
        {
            currentCount++;
            return true;
        }

        if (currentPublish is not null)
        {
            if (groups >= scratch.Length - 1)
            {
                return false;
            }

            scratch[groups++] = new SettledPublish(currentPublish, currentGeneration, currentCount);
        }

        currentPublish = publish;
        currentGeneration = generation;
        currentCount = 1;
        return true;
    }

    private static void FlushCurrent(
        SettledPublish[] scratch,
        PendingPublish? currentPublish,
        long currentGeneration,
        int currentCount,
        ref int groups)
    {
        if (currentPublish is not null)
        {
            scratch[groups++] = new SettledPublish(currentPublish, currentGeneration, currentCount);
        }
    }

    private SettledPublish[] RentSettledScratch() =>
        Interlocked.Exchange(ref _settledScratch, value: null)
        ?? new SettledPublish[Math.Min(_ring.Length, SettledScratchCapacity)];

    private void ReturnSettledScratch(SettledPublish[] scratch) =>
        Interlocked.CompareExchange(ref _settledScratch, scratch, comparand: null);

    private int ExtractThroughLocked(
        ulong key,
        SettledPublish[] scratch,
        out int groups,
        out bool hasMore)
    {
        groups = 0;
        hasMore = false;
        var settled = 0;
        PendingPublish? currentPublish = null;
        long currentGeneration = 0;
        var currentCount = 0;
        for (var i = 0; i < _count && _ring[(_head + i) & _mask].Key <= key; i++)
        {
            ref var entry = ref _ring[(_head + i) & _mask];
            if (entry.Publish is not { } publish)
            {
                continue;
            }

            if (!TryAccumulate(
                    publish,
                    entry.Generation,
                    scratch,
                    ref currentPublish,
                    ref currentGeneration,
                    ref currentCount,
                    ref groups))
            {
                hasMore = true;
                break;
            }

            entry = new PublishWindowEntry(entry.Key, publish: null, generation: 0);
            settled++;
        }

        FlushCurrent(scratch, currentPublish, currentGeneration, currentCount, ref groups);
        return settled;
    }

    private int ExtractKeysLocked(
        ReadOnlySpan<ulong> keys,
        ref int offset,
        SettledPublish[] scratch,
        out int groups,
        out int headFreed)
    {
        groups = 0;
        headFreed = 0;
        var settled = 0;
        var cursor = 0;
        PendingPublish? currentPublish = null;
        long currentGeneration = 0;
        var currentCount = 0;
        while (offset < keys.Length)
        {
            var key = keys[offset];
            if (!TryPopHeadOrResolveLocked(
                    key,
                    ref cursor,
                    scratch,
                    ref currentPublish,
                    ref currentGeneration,
                    ref currentCount,
                    ref groups,
                    ref headFreed,
                    out var entrySettled))
            {
                break;
            }

            settled += entrySettled;
            offset++;
        }

        FlushCurrent(scratch, currentPublish, currentGeneration, currentCount, ref groups);
        return settled;
    }

    private int ExtractBigEndianKeysLocked(
        ReadOnlySpan<byte> bigEndianKeys,
        int keyCount,
        ref int offset,
        SettledPublish[] scratch,
        out int groups,
        out int headFreed)
    {
        groups = 0;
        headFreed = 0;
        var settled = 0;
        var cursor = 0;
        PendingPublish? currentPublish = null;
        long currentGeneration = 0;
        var currentCount = 0;
        while (offset < keyCount)
        {
            var key = BinaryPrimitives.ReadUInt64BigEndian(bigEndianKeys[(offset * sizeof(ulong))..]);
            if (!TryPopHeadOrResolveLocked(
                    key,
                    ref cursor,
                    scratch,
                    ref currentPublish,
                    ref currentGeneration,
                    ref currentCount,
                    ref groups,
                    ref headFreed,
                    out var entrySettled))
            {
                break;
            }

            settled += entrySettled;
            offset++;
        }

        FlushCurrent(scratch, currentPublish, currentGeneration, currentCount, ref groups);
        return settled;
    }

#pragma warning disable S107 // Zero-allocation confirm hot path passes ring accumulators by ref.
    private bool TryPopHeadOrResolveLocked(
        ulong key,
        ref int cursor,
        SettledPublish[] scratch,
        ref PendingPublish? currentPublish,
        ref long currentGeneration,
        ref int currentCount,
        ref int groups,
        ref int headFreed,
        out int entrySettled)
#pragma warning restore S107
    {
        if (cursor == 0
            && _count > 0
            && _ring[_head].Key == key)
        {
            ref var headEntry = ref _ring[_head];
            if (headEntry.Publish is { } publish)
            {
                if (!TryAccumulate(
                        publish,
                        headEntry.Generation,
                        scratch,
                        ref currentPublish,
                        ref currentGeneration,
                        ref currentCount,
                        ref groups))
                {
                    entrySettled = 0;
                    return false;
                }

                entrySettled = 1;
            }
            else
            {
                entrySettled = 0;
            }

            headEntry = default;
            _head = (_head + 1) & _mask;
            _count--;
            headFreed++;
            return true;
        }

        return TryResolveEntryLocked(
            key,
            ref cursor,
            scratch,
            ref currentPublish,
            ref currentGeneration,
            ref currentCount,
            ref groups,
            out entrySettled);
    }

#pragma warning disable S107 // Zero-allocation confirm hot path passes ring accumulators by ref.
    private bool TryResolveEntryLocked(
        ulong key,
        ref int cursor,
        SettledPublish[] scratch,
        ref PendingPublish? currentPublish,
        ref long currentGeneration,
        ref int currentCount,
        ref int groups,
        out int entrySettled)
#pragma warning restore S107
    {
        int index;
        if (cursor < _count
            && _ring[(_head + cursor) & _mask].Key == key)
        {
            index = cursor++;
        }
        else
        {
            index = Find(key);
            if (index < 0)
            {
                entrySettled = 0;
                return true;
            }

            cursor = index + 1;
        }

        ref var entry = ref _ring[(_head + index) & _mask];
        if (entry.Publish is not { } publish)
        {
            entrySettled = 0;
            return true;
        }

        if (!TryAccumulate(
                publish,
                entry.Generation,
                scratch,
                ref currentPublish,
                ref currentGeneration,
                ref currentCount,
                ref groups))
        {
            entrySettled = 0;
            return false;
        }

        entry = new PublishWindowEntry(entry.Key, publish: null, generation: 0);
        entrySettled = 1;
        return true;
    }

    private int Find(ulong key)
    {
        if (_count == 0)
        {
            return -1;
        }

        var first = _ring[_head].Key;
        if (key < first)
        {
            return -1;
        }

        var dense = key - first;
        if (dense < (ulong)_count
            && _ring[(_head + (int)dense) & _mask].Key == key)
        {
            return (int)dense;
        }

        var low = 0;
        var high = _count - 1;
        while (low <= high)
        {
            var middle = low + ((high - low) >> 1);
            var candidate = _ring[(_head + middle) & _mask].Key;
            if (candidate == key)
            {
                return middle;
            }

            if (candidate < key)
            {
                low = middle + 1;
            }
            else
            {
                high = middle - 1;
            }
        }

        return -1;
    }

    private bool TryDetachAtLocked(
        int index,
        [NotNullWhen(true)] out PendingPublish? publish,
        out long generation)
    {
        ref var entry = ref _ring[(_head + index) & _mask];
        if (entry.Publish is not { } found)
        {
            publish = null;
            generation = 0;
            return false;
        }

        publish = found;
        generation = entry.Generation;
        entry = new PublishWindowEntry(entry.Key, publish: null, generation: 0);
        return true;
    }

    private int AdvanceHeadLocked()
    {
        var freed = 0;
        while (_count > 0
               && _ring[_head].Publish is null)
        {
            _ring[_head] = default;
            _head = (_head + 1) & _mask;
            _count--;
            freed++;
        }

        return freed;
    }
}
