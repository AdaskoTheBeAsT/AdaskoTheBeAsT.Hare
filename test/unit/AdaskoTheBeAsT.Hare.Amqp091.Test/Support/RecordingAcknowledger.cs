using System.Collections.Generic;
using System.Globalization;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>What the user of the library writes to test a handler.</summary>
internal sealed class RecordingAcknowledger : IAmqp091Acknowledger
{
    public List<string> Calls { get; } = [];

    public void Ack(
        ulong deliveryTag,
        bool multiple = false) =>
        Calls.Add(string.Create(CultureInfo.InvariantCulture, $"ack {deliveryTag} {multiple}"));

    public void Nack(
        ulong deliveryTag,
        bool multiple = false,
        bool requeue = true) =>
        Calls.Add(string.Create(CultureInfo.InvariantCulture, $"nack {deliveryTag} {multiple} {requeue}"));

    public void Reject(
        ulong deliveryTag,
        bool requeue = true) =>
        Calls.Add(string.Create(CultureInfo.InvariantCulture, $"reject {deliveryTag} {requeue}"));
}
