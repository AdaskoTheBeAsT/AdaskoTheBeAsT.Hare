using System;
using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Requests;

/// <summary>
/// The requests of one channel in the order in which they were sent, which is also the order of the replies. The owner
/// serializes access.
/// </summary>
internal sealed class RequestQueue
{
    private readonly Queue<PendingRequest> _requests = new();

    public void Enqueue(PendingRequest request) => _requests.Enqueue(request);

    /// <summary>Returns the request that a reply belongs to and leaves it in the queue.</summary>
    public PendingRequest Peek(uint reply)
    {
        if (!_requests.TryPeek(out var request))
        {
            throw new HareProtocolException(
                $"The broker sent method {MethodIds.Describe(reply)}, which answers no request.");
        }

        return request.Accepts(reply)
            ? request
            : throw new HareProtocolException(
                $"The broker answered {request.Call.Name} with method {MethodIds.Describe(reply)}.");
    }

    public PendingRequest Dequeue(uint reply)
    {
        var request = Peek(reply);
        _requests.Dequeue();
        return request;
    }

    /// <summary>
    /// Gives the reply to the oldest request. A reply that cannot be read throws and leaves the request in the queue, so
    /// it fails together with the connection instead of waiting forever.
    /// </summary>
    public void Complete(
        uint reply,
        ref WireReader reader)
    {
        Peek(reply).Complete(ref reader);
        _requests.Dequeue();
    }

    public void FailAll(Func<PendingRequest, Exception> createError)
    {
        ArgumentNullException.ThrowIfNull(createError);
        while (_requests.TryDequeue(out var request))
        {
            request.Fail(createError(request));
        }
    }
}
