using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Core.Test.Resilience;

internal sealed class FakeConnection : ISupervisedConnection
{
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _disposals;

    public bool IsOpen => !_completion.Task.IsCompleted;

    public Task Completion => _completion.Task;

    public int Disposals => Volatile.Read(ref _disposals);

    public void Lose() => _completion.TrySetResult();

    public ValueTask DisposeAsync()
    {
        Interlocked.Increment(ref _disposals);
        _completion.TrySetResult();
        return ValueTask.CompletedTask;
    }
}
