using System;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp091.Requests;

/// <summary>A request that waits for its reply.</summary>
internal abstract class PendingRequest
{
    protected PendingRequest(MethodCall call)
    {
        Call = call;
    }

    public MethodCall Call { get; }

    public virtual bool Accepts(uint reply) => reply == Call.Reply;

    public abstract void Complete(ref WireReader reader);

    public abstract void Fail(Exception error);
}
