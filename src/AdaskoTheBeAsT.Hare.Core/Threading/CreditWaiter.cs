using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>A pooled waiter in the queue of a <see cref="CreditGate"/>. Its result is the number of credits.</summary>
/// <remarks>
/// The links, <see cref="Maximum"/>, <see cref="Granted"/> and <see cref="IsQueued"/> are guarded by the lock of the
/// gate until the waiter is detached to be signaled.
/// </remarks>
internal sealed class CreditWaiter
    : IValueTaskSource,
        IValueTaskSource<int>,
        IThreadPoolWorkItem
{
    private readonly CreditGate _owner;

    private GlobalValueTaskSourceCore<int> _core = default;

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification = "The registration is disposed in GetResult, before the pooled object is reused.")]
    private CancellationTokenRegistration _registration;

    public CreditWaiter(CreditGate owner)
    {
        _owner = owner;
    }

    public CreditWaiter? Previous { get; set; }

    public CreditWaiter? Next { get; set; }

    public bool IsQueued { get; set; }

    /// <summary>Gets or sets the number of credits that the waiter takes at most.</summary>
    public int Maximum { get; set; }

    /// <summary>Gets or sets the credits assigned when the waiter was detached from the queue.</summary>
    public int Granted { get; set; }

    public ValueTask WaitAsync(CancellationToken cancellationToken)
    {
        var version = _core.Version;
        RegisterCancellation(cancellationToken);
        return new ValueTask(this, version);
    }

    public ValueTask<int> WaitForCountAsync(CancellationToken cancellationToken)
    {
        var version = _core.Version;
        RegisterCancellation(cancellationToken);
        return new ValueTask<int>(this, version);
    }

    public void SetResult(int count) => _core.SetResult(count, this);

    public void SetException(Exception exception) => _core.SetException(exception, this);

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags, this);

    public int GetResult(short token)
    {
        try
        {
            return _core.GetResult(token);
        }
        finally
        {
            // Dispose waits for a running callback, so no callback can reach the waiter after it is reused.
            _registration.Dispose();
            _registration = default;
            _core.Reset();
            _owner.Return(this);
        }
    }

    void IValueTaskSource.GetResult(short token) => GetResult(token);

    void IThreadPoolWorkItem.Execute() => _core.InvokeContinuation();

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
                token) =>
            {
                var waiter = (CreditWaiter)state!;
                waiter._owner.Cancel(waiter, token);
            },
            this);
    }
}
