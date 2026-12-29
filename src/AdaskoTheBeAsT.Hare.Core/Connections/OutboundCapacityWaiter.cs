using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>A pooled waiter in the backpressure queue of an <see cref="OutboundQueue"/>.</summary>
/// <remarks>The links and <see cref="IsQueued"/> are guarded by the lock of the queue.</remarks>
internal sealed class OutboundCapacityWaiter
    : IValueTaskSource,
        IThreadPoolWorkItem
{
    private readonly OutboundQueue _owner;

    private GlobalValueTaskSourceCore<bool> _core = default;

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification = "The registration is disposed in GetResult, before the pooled object is reused.")]
    private CancellationTokenRegistration _registration;

    public OutboundCapacityWaiter(OutboundQueue owner)
    {
        _owner = owner;
    }

    public OutboundCapacityWaiter? Previous { get; set; }

    public OutboundCapacityWaiter? Next { get; set; }

    public bool IsQueued { get; set; }

    public short Prepare() => _core.Version;

    public ValueTask WaitAsync(
        short token,
        CancellationToken cancellationToken)
    {
        RegisterCancellation(cancellationToken);
        return new ValueTask(this, token);
    }

    public void SetResult() => _core.SetResult(result: true, this);

    public void SetCanceled(CancellationToken cancellationToken) =>
        _core.SetException(new OperationCanceledException(cancellationToken), this);

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource.OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags, this);

    void IThreadPoolWorkItem.Execute() => _core.InvokeContinuation();

    void IValueTaskSource.GetResult(short token)
    {
        var completedNormally = false;
        try
        {
            _core.GetResult(token);
            completedNormally = true;
        }
        finally
        {
            // Dispose waits for a running callback, so no callback can reach the waiter after it is reused.
            _registration.Dispose();
            _registration = default;
            _core.Reset();
            _owner.ReturnWaiter(this, wakeNext: completedNormally);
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
                canceledToken) =>
            {
                var waiter = (OutboundCapacityWaiter)state!;
                waiter._owner.CancelWaiter(waiter, canceledToken);
            },
            this);
    }
}
