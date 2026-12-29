using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp.Publishing;

/// <summary>One pending sender recovery transfer queued after reconciling <c>Attach.Unsettled</c>.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct PendingResumeAction
{
    public PendingResumeAction(
        ResumeActionKind kind,
        QueuedMessage message,
        DeliveryTag tag,
        DeliveryState? state,
        OutboundMessage resumePayload)
    {
        Kind = kind;
        Message = message;
        Tag = tag;
        State = state;
        ResumePayload = resumePayload;
    }

    public ResumeActionKind Kind { get; }

    public QueuedMessage Message { get; }

    public DeliveryTag Tag { get; }

    public DeliveryState? State { get; }

    public OutboundMessage ResumePayload { get; }
}
