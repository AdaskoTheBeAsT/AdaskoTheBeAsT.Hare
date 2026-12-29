namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>The counters of a session on the broker side.</summary>
internal sealed class BrokerSession
{
    public uint NextIncomingId { get; set; }

    public uint NextOutgoingId { get; set; }

    public uint NextDeliveryId { get; set; }

    public int TransfersSinceFlow { get; set; }

    public int MessagesSinceFlow { get; set; }

    public System.Collections.Generic.List<byte> PartialMessage { get; } = [];

    public uint PartialDeliveryId { get; set; }

    public byte[]? PartialDeliveryTag { get; set; }

    public byte[]? PartialTransactionId { get; set; }

    public bool PartialIsResumed { get; set; }

    public bool PartialIsSettled { get; set; }

    public int PartialFrames { get; set; }
}
