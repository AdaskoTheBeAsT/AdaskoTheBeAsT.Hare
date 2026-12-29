using System;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp091.Requests;

/// <summary>
/// A <c>basic.get</c>. It has two possible replies, and the one with a message is complete only after the content.
/// </summary>
internal sealed class PendingGet : PendingRequest<Amqp091GetResult?>
{
    public PendingGet(
        MethodCall call,
        bool noAck,
        Action<Amqp091GetResult?> onLateReply)
        : base(call, static (ref _) => null, onLateReply)
    {
        NoAck = noAck;
    }

    public bool NoAck { get; }

    public override bool Accepts(uint reply) => reply is MethodIds.BasicGetOk or MethodIds.BasicGetEmpty;
}
