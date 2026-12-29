using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>Per-delivery state retained across link drops for AMQP 1.0 receiver link recovery.</summary>
internal sealed class TrackedInboundDelivery
{
    public TrackedInboundDelivery(DeliveryTag tag)
    {
        Tag = tag;
    }

    public DeliveryTag Tag { get; }

    public DeliveryState? LocalState { get; set; }

    public SettleAction? PendingAction { get; set; }

    public AmqpMap? PendingAnnotations { get; set; }

    public ReceiveBlock? PartialAssembly { get; set; }

    public int PartialLength { get; set; }

    public AmqpDelivery? ActiveDelivery { get; set; }

    public ConsumerLink? CurrentLink { get; set; }

    public uint CurrentDeliveryId { get; set; }

    public void ReleasePartial()
    {
        PartialAssembly?.Release();
        PartialAssembly = null;
        PartialLength = 0;
    }
}
