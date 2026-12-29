using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>The answer to a queue declaration.</summary>
/// <param name="Name">The name of the queue, which the broker chose when none was given.</param>
/// <param name="MessageCount">The number of messages that are ready for delivery.</param>
/// <param name="ConsumerCount">The number of consumers.</param>
[StructLayout(LayoutKind.Auto)]
public readonly record struct Amqp091QueueInfo(
    string Name,
    long MessageCount,
    long ConsumerCount);
