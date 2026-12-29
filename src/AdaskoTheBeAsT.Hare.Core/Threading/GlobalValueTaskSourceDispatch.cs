using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>
/// Shared static dispatch helpers for <see cref="GlobalValueTaskSourceCore{TResult}"/>.
/// </summary>
internal static class GlobalValueTaskSourceDispatch
{
    private static readonly SendOrPostCallback PostWorkItemCallback =
        static state => ((IThreadPoolWorkItem)state!).Execute();

    private static readonly Action<object?> InvokeWorkItemAction =
        static state => ((IThreadPoolWorkItem)state!).Execute();

    private static readonly ContextCallback InvokePendingCallback = static _ =>
    {
        var continuation = _pendingContinuation;
        var state = _pendingState;
        _pendingContinuation = null;
        _pendingState = null;
        continuation?.Invoke(state);
    };

    [ThreadStatic]
    private static Action<object?>? _pendingContinuation;

    [ThreadStatic]
    private static object? _pendingState;

    public static Action<object?> CompletedSentinel { get; } = static _ => { };

    [SuppressMessage(
        "Usage",
        "VSTHRD001:Avoid legacy thread switching APIs",
        Justification =
            "IValueTaskSource.OnCompleted honors a caller's captured SynchronizationContext by posting asynchronously to it.")]
    public static void DispatchToContext(
        object capturedContext,
        IThreadPoolWorkItem workItem)
    {
        switch (capturedContext)
        {
            case SynchronizationContext synchronizationContext:
                synchronizationContext.Post(PostWorkItemCallback, workItem);
                break;
            case TaskScheduler taskScheduler:
                _ = Task.Factory.StartNew(
                    InvokeWorkItemAction,
                    workItem,
                    CancellationToken.None,
                    TaskCreationOptions.DenyChildAttach,
                    taskScheduler);
                break;
            default:
                ThreadPool.UnsafeQueueUserWorkItem(workItem, preferLocal: false);
                break;
        }
    }

    public static void RunInExecutionContext(
        ExecutionContext executionContext,
        Action<object?> continuation,
        object? state)
    {
        _pendingContinuation = continuation;
        _pendingState = state;
        try
        {
            ExecutionContext.Run(executionContext, InvokePendingCallback, state: null);
        }
        finally
        {
            _pendingContinuation = null;
            _pendingState = null;
        }
    }
}
