using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>
/// A reusable <see cref="IValueTaskSource"/> core that always runs continuations asynchronously and targets the
/// global thread-pool queue when no custom scheduling context is captured, so transport loops do not trap caller
/// continuations in their thread-local queue.
/// </summary>
[SuppressMessage(
    "Concurrency",
    "ParallelChecker:Data race",
    Justification =
        "Fields are synchronized by atomic _state transitions between OnCompleted and SetResult/SetException, and Reset runs only under exclusive owner access.")]
internal struct GlobalValueTaskSourceCore<TResult>
{
    private const int StatePending = 0;
    private const int StateWaiting = 1;
    private const int StateCompleted = 2;

    private Action<object?>? _continuation;
    private object? _continuationState;

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification =
            "Captured ExecutionContext instances are immutable shared snapshots and do not require disposal.")]
    private ExecutionContext? _executionContext;

    private object? _capturedContext;
    private ExceptionDispatchInfo? _error;
    private TResult? _result;
    private int _state;
    private short _version;

    /// <summary>Gets the token identifying the current operation.</summary>
    public readonly short Version => Volatile.Read(ref Unsafe.AsRef(in _version));

    /// <summary>Completes the operation with <paramref name="result"/>.</summary>
    public void SetResult(
        TResult result,
        IThreadPoolWorkItem workItem)
    {
        if (Volatile.Read(ref _state) == StateCompleted)
        {
            ThrowAlreadyCompleted();
        }

        _result = result;
        SignalCompletion(workItem);
    }

    /// <summary>Completes the operation with <paramref name="error"/>.</summary>
    public void SetException(
        Exception error,
        IThreadPoolWorkItem workItem)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (Volatile.Read(ref _state) == StateCompleted)
        {
            ThrowAlreadyCompleted();
        }

        _error = ExceptionDispatchInfo.Capture(error);
        SignalCompletion(workItem);
    }

    /// <summary>Returns the current status of the operation identified by <paramref name="token"/>.</summary>
    public readonly ValueTaskSourceStatus GetStatus(short token)
    {
        ValidateToken(token);
        if (Volatile.Read(ref Unsafe.AsRef(in _state)) != StateCompleted)
        {
            return ValueTaskSourceStatus.Pending;
        }

        if (_error is null)
        {
            return ValueTaskSourceStatus.Succeeded;
        }

        return _error.SourceException is OperationCanceledException
            ? ValueTaskSourceStatus.Canceled
            : ValueTaskSourceStatus.Faulted;
    }

    /// <summary>Registers the continuation to invoke when the operation completes.</summary>
    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags,
        IThreadPoolWorkItem workItem)
    {
        ArgumentNullException.ThrowIfNull(continuation);
        ValidateToken(token);
        if (Volatile.Read(ref _continuation) is not null)
        {
            ThrowMultipleContinuations();
        }

        _continuation = continuation;
        _continuationState = state;
        if (flags != ValueTaskSourceOnCompletedFlags.None)
        {
            CaptureContexts(flags);
        }

        var previous = Interlocked.CompareExchange(ref _state, StateWaiting, StatePending);
        if (previous != StatePending)
        {
            HandleOnCompletedRace(previous, workItem);
        }
    }

    /// <summary>Gets the result of the completed operation, rethrowing any recorded exception.</summary>
    public readonly TResult GetResult(short token)
    {
        ValidateToken(token);
        if (Volatile.Read(ref Unsafe.AsRef(in _state)) != StateCompleted)
        {
            ThrowNotCompleted();
        }

        if (_error is { } error)
        {
            error.Throw();
        }

        return _result!;
    }

    /// <summary>Resets the core for reuse and advances <see cref="Version"/>.</summary>
    public void Reset()
    {
        Volatile.Write(ref _version, unchecked((short)(_version + 1)));
        _state = StatePending;
        _result = default;
        _error = null;
        _continuation = null;
        _continuationState = null;
        _executionContext = null;
        _capturedContext = null;
    }

    /// <summary>Invokes the registered continuation on the scheduled worker thread.</summary>
    public void InvokeContinuation()
    {
        var continuation = _continuation;
        var state = _continuationState;
        var executionContext = _executionContext;
        _continuation = GlobalValueTaskSourceDispatch.CompletedSentinel;
        _continuationState = null;
        _executionContext = null;
        _capturedContext = null;

        if (continuation is null
            || ReferenceEquals(continuation, GlobalValueTaskSourceDispatch.CompletedSentinel))
        {
            return;
        }

        if (executionContext is null)
        {
            continuation(state);
        }
        else
        {
            GlobalValueTaskSourceDispatch.RunInExecutionContext(executionContext, continuation, state);
        }
    }

    [DoesNotReturn]
    private static void ThrowInvalidToken() =>
        throw new InvalidOperationException("The token does not match the current operation.");

    [DoesNotReturn]
    private static void ThrowAlreadyCompleted() =>
        throw new InvalidOperationException("The operation has already completed.");

    [DoesNotReturn]
    private static void ThrowNotCompleted() => throw new InvalidOperationException("The operation has not completed.");

    [DoesNotReturn]
    private static void ThrowMultipleContinuations() =>
        throw new InvalidOperationException("A continuation is already registered for this operation.");

    private void SignalCompletion(IThreadPoolWorkItem workItem)
    {
        var previous = Interlocked.Exchange(ref _state, StateCompleted);
        if (previous == StateWaiting)
        {
            Dispatch(workItem);
        }
        else if (previous == StateCompleted)
        {
            ThrowAlreadyCompleted();
        }
    }

    private readonly void HandleOnCompletedRace(
        int previous,
        IThreadPoolWorkItem workItem)
    {
        if (previous == StateCompleted)
        {
            Dispatch(workItem);
        }
        else
        {
            ThrowMultipleContinuations();
        }
    }

    private readonly void Dispatch(IThreadPoolWorkItem workItem)
    {
        var capturedContext = _capturedContext;
        if (capturedContext is null)
        {
            ThreadPool.UnsafeQueueUserWorkItem(workItem, preferLocal: false);
            return;
        }

        GlobalValueTaskSourceDispatch.DispatchToContext(capturedContext, workItem);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void CaptureContexts(ValueTaskSourceOnCompletedFlags flags)
    {
#pragma warning disable MA0192 // Bitwise check avoids Enum.HasFlag boxing in unoptimized/Tier0 JIT on the zero-allocation hot path.
        if ((flags & ValueTaskSourceOnCompletedFlags.FlowExecutionContext) != ValueTaskSourceOnCompletedFlags.None)
        {
            _executionContext = ExecutionContext.Capture();
        }

        if ((flags & ValueTaskSourceOnCompletedFlags.UseSchedulingContext) != ValueTaskSourceOnCompletedFlags.None)
#pragma warning restore MA0192
        {
            var synchronizationContext = SynchronizationContext.Current;
            if (synchronizationContext is not null
                && synchronizationContext.GetType() != typeof(SynchronizationContext))
            {
                _capturedContext = synchronizationContext;
            }
            else
            {
                var taskScheduler = TaskScheduler.Current;
                if (taskScheduler != TaskScheduler.Default)
                {
                    _capturedContext = taskScheduler;
                }
            }
        }
    }

    private readonly void ValidateToken(short token)
    {
        if (token != Volatile.Read(ref Unsafe.AsRef(in _version)))
        {
            ThrowInvalidToken();
        }
    }
}
