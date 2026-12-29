using System;
using System.Buffers.Binary;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AwesomeAssertions;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>A frame that the client sent.</summary>
internal sealed record BrokerFrame(
    byte Type,
    ushort Channel,
    byte[] Payload)
{
    /// <summary>Gets the class and method number, or 0 for other frames.</summary>
    public uint Method => Type == FrameTypes.Method ? BinaryPrimitives.ReadUInt32BigEndian(Payload) : 0;

    /// <summary>Gets a reader for the arguments behind the method number.</summary>
    public WireReader Arguments => new(Payload.AsSpan(sizeof(uint)));

    /// <summary>
    /// Gets a text such as <c>nack 5 requeue</c>, or <see langword="null"/> when the frame settles nothing.
    /// </summary>
    public string? Settlement
    {
        get
        {
            var name = Method switch
            {
                MethodIds.BasicAck => "ack",
                MethodIds.BasicNack => "nack",
                MethodIds.BasicReject => "reject",
                _ => null,
            };
            if (name is null)
            {
                return null;
            }

            var arguments = Arguments;
            var deliveryTag = arguments.ReadUInt64();

            // Adjacent bits share one octet, the first one in the lowest bit.
            var bits = arguments.ReadByte();
            arguments.IsEmpty.Should().BeTrue();
            var requeueBit = Method == MethodIds.BasicReject ? 0b01 : 0b10;
            var multiple = Method != MethodIds.BasicReject && (bits & 0b01) != 0 ? " multiple" : string.Empty;
            var requeue = (bits & requeueBit) != 0 ? " requeue" : string.Empty;
            return string.Create(CultureInfo.InvariantCulture, $"{name} {deliveryTag}{multiple}{requeue}");
        }
    }

    /// <summary>Describes the frame in failed assertions. The generated method cannot print the reader.</summary>
    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"channel {Channel} {MethodIds.Describe(Method)}");
}
