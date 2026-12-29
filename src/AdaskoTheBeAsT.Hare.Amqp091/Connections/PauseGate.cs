using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp091.Connections;

/// <summary>Holds publishers back while the broker asks for a pause.</summary>
internal sealed class PauseGate
{
    private readonly Lock _gate = new();
    private TaskCompletionSource? _resumed;
    private bool _isReleased;

    public bool IsPaused => Volatile.Read(ref _resumed) is not null;

    public void Pause()
    {
        lock (_gate)
        {
            if (!_isReleased
                && _resumed is null)
            {
                Volatile.Write(
                    ref _resumed,
                    new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            }
        }
    }

    public void Resume()
    {
        lock (_gate)
        {
            _resumed?.TrySetResult();
            Volatile.Write(ref _resumed, value: null);
        }
    }

    /// <summary>Resumes and ignores every later pause, so nobody waits for a broker that is gone.</summary>
    public void Release()
    {
        lock (_gate)
        {
            _isReleased = true;
            Resume();
        }
    }

    public Task WaitAsync(CancellationToken cancellationToken) =>
        Volatile.Read(ref _resumed)?.Task.WaitAsync(cancellationToken) ?? Task.CompletedTask;
}
