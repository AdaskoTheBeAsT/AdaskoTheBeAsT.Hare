using System;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>A complete message from the client.</summary>
internal sealed record BrokerMessage(
    BrokerLink Link,
    uint DeliveryId,
    int FrameCount,
    ReadOnlyMemory<byte> Encoded,
    byte[]? DeliveryTag = null,
    byte[]? TransactionId = null,
    bool IsResumed = false,
    bool IsSettled = false);
