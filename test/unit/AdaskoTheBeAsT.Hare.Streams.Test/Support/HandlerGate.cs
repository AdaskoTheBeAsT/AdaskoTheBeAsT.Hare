using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>A handler that waits until the test opens the gate.</summary>
internal sealed class HandlerGate
{
    private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentQueue<(ulong Offset, CancellationToken Token)> _calls = new();

    /// <summary>Gets a task that finishes when the handler runs for the first time.</summary>
    public Task Entered => _entered.Task;

    public ulong[] Offsets => [.. _calls.Select(call => call.Offset)];

    /// <summary>Gets a value indicating whether the client asked the running handlers to stop.</summary>
    public bool IsStopRequested => _calls.Any(call => call.Token.IsCancellationRequested);

    public void Open() => _open.TrySetResult();

    /// <summary>Waits for the gate and ignores the token.</summary>
    public async ValueTask HandleAsync(
        StreamDelivery delivery,
        CancellationToken cancellationToken)
    {
        Enter(delivery, cancellationToken);
        await _open.Task;
    }

    /// <summary>Waits for the gate or for the token.</summary>
    public async ValueTask HandleObedientlyAsync(
        StreamDelivery delivery,
        CancellationToken cancellationToken)
    {
        Enter(delivery, cancellationToken);
        await _open.Task.WaitAsync(cancellationToken);
    }

    private void Enter(
        StreamDelivery delivery,
        CancellationToken cancellationToken)
    {
        _calls.Enqueue((delivery.Offset, cancellationToken));
        _entered.TrySetResult();
    }
}
