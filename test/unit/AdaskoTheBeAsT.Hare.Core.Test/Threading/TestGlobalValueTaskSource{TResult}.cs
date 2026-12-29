using System;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Core.Test.Threading;

internal sealed class TestGlobalValueTaskSource<TResult>
    : IValueTaskSource<TResult>,
        IThreadPoolWorkItem
{
    private GlobalValueTaskSourceCore<TResult> _core = default;

    public short Version => _core.Version;

    public ValueTask<TResult> WaitAsync() => new(this, _core.Version);

    public void SetResult(TResult result) => _core.SetResult(result, this);

    public void SetException(Exception error) => _core.SetException(error, this);

    public void Reset() => _core.Reset();

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags, this);

    public TResult GetResult(short token) => _core.GetResult(token);

    void IThreadPoolWorkItem.Execute() => _core.InvokeContinuation();
}
