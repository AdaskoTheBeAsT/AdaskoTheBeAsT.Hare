using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>A handler that waits until the test opens the gate.</summary>
internal sealed class HandlerGate
{
    private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentQueue<(ulong DeliveryTag, CancellationToken Token)> _calls = new();

    /// <summary>Gets a task that finishes when the handler runs for the first time.</summary>
    public Task Entered => _entered.Task;

    public int Calls => _calls.Count;

    public ulong[] DeliveryTags => [.. _calls.Select(call => call.DeliveryTag)];

    /// <summary>Gets a value indicating whether the client asked the running handlers to stop.</summary>
    public bool IsStopRequested => _calls.Any(call => call.Token.IsCancellationRequested);

    public void Open() => _open.TrySetResult();

    /// <summary>Waits for the gate and ignores the token.</summary>
    public async ValueTask HandleAsync(
        Amqp091Delivery delivery,
        CancellationToken cancellationToken)
    {
        Enter(delivery, cancellationToken);
        await _open.Task;
    }

    /// <summary>Waits for the gate or for the token.</summary>
    public async ValueTask HandleObedientlyAsync(
        Amqp091Delivery delivery,
        CancellationToken cancellationToken)
    {
        Enter(delivery, cancellationToken);
        await _open.Task.WaitAsync(cancellationToken);
    }

    private void Enter(
        Amqp091Delivery delivery,
        CancellationToken cancellationToken)
    {
        _calls.Enqueue((delivery.DeliveryTag, cancellationToken));
        _entered.TrySetResult();
    }
}
