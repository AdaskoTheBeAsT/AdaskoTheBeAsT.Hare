namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>A sequence of messages prepared for batched transfer encoding.</summary>
internal interface IOutboundMessageBatch
{
    int Count { get; }

    OutboundMessage Get(int index);
}
