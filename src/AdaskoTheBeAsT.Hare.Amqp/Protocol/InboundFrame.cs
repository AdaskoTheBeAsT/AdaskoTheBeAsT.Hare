using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The parts of a received frame.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct InboundFrame
{
    public const int HeaderSize = 8;
    public const byte AmqpType = 0;
    public const byte SaslType = 1;

    private const int WordSize = 4;

    private InboundFrame(
        byte type,
        ushort channel,
        int bodyStart,
        ReadOnlySpan<byte> body)
    {
        Type = type;
        Channel = channel;
        BodyStart = bodyStart;
        Body = body;
    }

    public byte Type { get; }

    public ushort Channel { get; }

    /// <summary>Gets the position of <see cref="Body"/> in the frame.</summary>
    public int BodyStart { get; }

    public ReadOnlySpan<byte> Body { get; }

    /// <summary>Returns whether the bytes are a protocol header, which has no length field.</summary>
    public static bool IsProtocolHeader(ReadOnlySpan<byte> frame) => frame.StartsWith("AMQP"u8);

    public static InboundFrame Parse(ReadOnlySpan<byte> frame)
    {
        var bodyStart = frame[4] * WordSize;
        if (bodyStart < HeaderSize
            || bodyStart > frame.Length)
        {
            throw new HareProtocolException("The broker sent a frame with an invalid data offset.");
        }

        var type = frame[5];
        if (type is not AmqpType and not SaslType)
        {
            throw new HareProtocolException("The broker sent a frame of an unknown type.");
        }

        return new InboundFrame(type, BinaryPrimitives.ReadUInt16BigEndian(frame[6..]), bodyStart, frame[bodyStart..]);
    }
}
