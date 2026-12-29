using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Amqp.Consuming;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Transactions;

/// <summary>Tracks a received delivery retired inside an AMQP 1.0 transaction until discharge completes.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct RetiredDelivery(
    AmqpDelivery Delivery,
    ConsumerLink Link,
    uint DeliveryId,
    SettleAction Action,
    AmqpMap? Annotations);
