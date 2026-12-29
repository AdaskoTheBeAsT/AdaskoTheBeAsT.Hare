using System;
using System.Threading;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client.Reliable;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

/// <summary>Finishes a task after a number of signals. A scenario uses a new one for every run.</summary>
public sealed class Countdown
{
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _remaining;

    public Countdown(int count) => _remaining = count;

    public Task Completion => _completion.Task;

    public void Signal(int count = 1)
    {
        if (Interlocked.Add(ref _remaining, -count) == 0)
        {
            _completion.TrySetResult();
        }
    }

    /// <summary>Counts the messages of a confirmation of the official stream client.</summary>
    public void Signal(MessagesConfirmation confirmation)
    {
        ArgumentNullException.ThrowIfNull(confirmation);
        if (confirmation.Status == ConfirmationStatus.Confirmed)
        {
            Signal(confirmation.Messages.Count);
        }
        else
        {
            _completion.TrySetException(
                new InvalidOperationException($"The broker answered {confirmation.Status}."));
        }
    }
}
