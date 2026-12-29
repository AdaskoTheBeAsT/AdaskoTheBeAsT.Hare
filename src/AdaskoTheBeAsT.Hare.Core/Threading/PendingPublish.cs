using System;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>
/// The awaitable side of one publish call, which covers one message or a batch. Instances are pooled.
/// </summary>
/// <remarks>
/// One 64-bit state holds the generation number, the messages that still wait for an answer and a completed flag.
/// Every change is a compare-and-swap over all three, so a late broker answer for a canceled publish cannot touch
/// the next user of the same object.
/// </remarks>
public sealed class PendingPublish
    : IValueTaskSource,
        IThreadPoolWorkItem
{
    /// <summary>The largest number of messages in one call.</summary>
    public const int MaximumMessageCount = (1 << RemainingBits) - 1;

    private const int MaximumPooled = 8192;
    private const int RemainingBits = 24;
    private const int GenerationShift = RemainingBits + 1;
    private const long CompletedFlag = 1;

    private static readonly ConcurrentQueue<PendingPublish> Pool = new();
    private static int _pooled;

    [ThreadStatic]
    private static PendingPublish? _localSlot;

    private GlobalValueTaskSourceCore<bool> _core = default;

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification = "The registration is disposed in GetResult, before the pooled object is reused.")]
    private CancellationTokenRegistration _registration;

    private long _state;

    private PendingPublish()
    {
    }

    /// <summary>Gets the number that identifies the current use of this object.</summary>
    internal long Generation => Volatile.Read(ref _state) >> GenerationShift;

    /// <summary>Creates the operation for a call that publishes <paramref name="messageCount"/> messages.</summary>
    public static PendingPublish Rent(int messageCount = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(messageCount);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(messageCount, MaximumMessageCount);
        PendingPublish publish;
        if (_localSlot is { } local)
        {
            _localSlot = null;
            publish = local;
        }
        else if (Pool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref _pooled);
            publish = pooled;
        }
        else
        {
            publish = new PendingPublish();
        }

        Volatile.Write(ref publish._state, (publish.Generation << GenerationShift) | ((long)messageCount << 1));
        return publish;
    }

    /// <summary>Returns the task that the publisher awaits. Call it once and await the result at most once.</summary>
    public ValueTask WaitAsync(CancellationToken cancellationToken)
    {
        var version = _core.Version;
        RegisterCancellation(cancellationToken);
        return new ValueTask(this, version);
    }

    /// <summary>Gives back an object that was never awaited, because nothing was written.</summary>
    public void Discard()
    {
        if (TryClaim(Generation))
        {
            ReturnToPool();
        }
    }

    void IValueTaskSource.GetResult(short token)
    {
        try
        {
            _core.GetResult(token);
        }
        finally
        {
            // Dispose waits for a running callback, so no callback can reach the object after it is reused.
            _registration.Dispose();
            _registration = default;
            ReturnToPool();
        }
    }

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource.OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags, this);

    void IThreadPoolWorkItem.Execute() => _core.InvokeContinuation();

    /// <summary>
    /// Records the answer for one message. The first failure completes the whole call, and so does the last success.
    /// </summary>
    internal void Settle(
        long generation,
        Exception? failure) =>
        SettleMany(generation, count: 1, failure);

    /// <summary>
    /// Records the answer for <paramref name="count"/> messages of the same call in one state transition.
    /// </summary>
    internal void SettleMany(
        long generation,
        int count,
        Exception? failure)
    {
        if (failure is not null)
        {
            if (TryClaim(generation))
            {
                _core.SetException(failure, this);
            }

            return;
        }

        while (true)
        {
            var state = Volatile.Read(ref _state);
            if (state >> GenerationShift != generation
                || (state & CompletedFlag) != 0)
            {
                return;
            }

            var remaining = (int)((state >> 1) & MaximumMessageCount);
            var isLast = remaining <= count;
            var next = isLast
                ? (generation << GenerationShift) | CompletedFlag
                : state - ((long)count << 1);
            if (Interlocked.CompareExchange(ref _state, next, state) != state)
            {
                continue;
            }

            if (isLast)
            {
                _core.SetResult(result: true, this);
            }

            return;
        }
    }

    private static void ReturnToPool(PendingPublish publish)
    {
        publish._core.Reset();
        Volatile.Write(ref publish._state, (publish.Generation + 1) << GenerationShift);
        if (_localSlot is null)
        {
            _localSlot = publish;
            return;
        }

        if (Interlocked.Increment(ref _pooled) <= MaximumPooled)
        {
            Pool.Enqueue(publish);
        }
        else
        {
            Interlocked.Decrement(ref _pooled);
        }
    }

    private void RegisterCancellation(CancellationToken cancellationToken)
    {
        if (!cancellationToken.CanBeCanceled)
        {
            return;
        }

        _registration.Dispose();
        _registration = cancellationToken.UnsafeRegister(
            static (
                state,
                token) => ((PendingPublish)state!).Cancel(token),
            this);
    }

    private void Cancel(CancellationToken cancellationToken)
    {
        if (TryClaim(Generation))
        {
            _core.SetException(new OperationCanceledException(cancellationToken), this);
        }
    }

    private bool TryClaim(long generation)
    {
        while (true)
        {
            var state = Volatile.Read(ref _state);
            if (state >> GenerationShift != generation
                || (state & CompletedFlag) != 0)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _state, state | CompletedFlag, state) == state)
            {
                return true;
            }
        }
    }

    private void ReturnToPool() => ReturnToPool(this);
}
