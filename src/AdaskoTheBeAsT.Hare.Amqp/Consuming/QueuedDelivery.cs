using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Amqp.Engine;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>A message that waits for a handler, with the link it came from.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct QueuedDelivery(
    ConsumerLink Link,
    ReceivedMessage Message);
