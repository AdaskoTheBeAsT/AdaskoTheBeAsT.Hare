using System;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace AdaskoTheBeAsT.Hare.OfficialClients;

/// <summary>
/// Lets a caller of the official stream client wait for the confirmation of its own message. The client has no call for
/// that. It only reports the confirmed messages to a callback.
/// </summary>
public sealed class TrackedMessage : Message
{
    private readonly TaskCompletionSource _confirmation = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TrackedMessage(byte[] body)
        : base(body)
    {
    }

    public Task Confirmation => _confirmation.Task;

    public void Complete(ConfirmationStatus status)
    {
        if (status == ConfirmationStatus.Confirmed)
        {
            _confirmation.TrySetResult();
        }
        else
        {
            _confirmation.TrySetException(new InvalidOperationException($"The broker answered {status}."));
        }
    }
}
