using System.Collections.Generic;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>What the user of the library writes to test a handler.</summary>
internal sealed class RecordingAcknowledger : IAmqp091Acknowledger
{
    public List<string> Calls { get; } = [];

    public void Ack(
        ulong deliveryTag,
        bool multiple = false) =>
        Calls.Add($"ack {deliveryTag} {multiple}");

    public void Nack(
        ulong deliveryTag,
        bool multiple = false,
        bool requeue = true) =>
        Calls.Add($"nack {deliveryTag} {multiple} {requeue}");

    public void Reject(
        ulong deliveryTag,
        bool requeue = true) =>
        Calls.Add($"reject {deliveryTag} {requeue}");
}
