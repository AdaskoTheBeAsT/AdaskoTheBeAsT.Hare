using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// Settles a delivery after its handler returned. Unlike the delivery, it stays valid. Use it with
/// <see cref="Amqp091AcknowledgeMode.Manual"/>.
/// </summary>
/// <param name="Channel">The channel that received the message.</param>
/// <param name="DeliveryTag">The number of the delivery on that channel.</param>
[StructLayout(LayoutKind.Auto)]
public readonly record struct Amqp091DeliveryReceipt(
    IAmqp091Acknowledger Channel,
    ulong DeliveryTag)
{
    /// <summary>Tells the broker that the message was processed.</summary>
    public void Ack() => Channel.Ack(DeliveryTag);

    /// <summary>Tells the broker that the message was not processed.</summary>
    public void Nack(bool requeue = true) => Channel.Nack(DeliveryTag, multiple: false, requeue);

    /// <summary>Tells the broker that processing failed, which counts towards the delivery limit of a quorum queue.</summary>
    public void Reject(bool requeue = true) => Channel.Reject(DeliveryTag, requeue);
}
