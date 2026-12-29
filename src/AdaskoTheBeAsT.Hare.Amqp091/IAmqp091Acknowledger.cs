namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settles deliveries by their number. The calls only queue a frame, so they never wait.</summary>
public interface IAmqp091Acknowledger
{
    /// <summary>Tells the broker that a message was processed.</summary>
    /// <param name="deliveryTag">The number of the delivery. Zero together with <paramref name="multiple"/> means all.</param>
    /// <param name="multiple">Whether every earlier unsettled delivery of the channel is meant too.</param>
    void Ack(
        ulong deliveryTag,
        bool multiple = false);

    /// <summary>Tells the broker that a message was not processed.</summary>
    /// <param name="deliveryTag">The number of the delivery. Zero together with <paramref name="multiple"/> means all.</param>
    /// <param name="multiple">Whether every earlier unsettled delivery of the channel is meant too.</param>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    void Nack(
        ulong deliveryTag,
        bool multiple = false,
        bool requeue = true);

    /// <summary>
    /// Tells the broker that processing one message failed. Unlike <see cref="Nack"/>, a quorum queue counts it
    /// towards the delivery limit.
    /// </summary>
    /// <param name="deliveryTag">The number of the delivery.</param>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    void Reject(
        ulong deliveryTag,
        bool requeue = true);
}
