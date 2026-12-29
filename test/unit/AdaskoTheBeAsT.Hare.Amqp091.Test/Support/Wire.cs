using System;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>Builds what goes over the wire.</summary>
internal static class Wire
{
    public static byte[] Write(Action<PooledBufferWriter> write)
    {
        using var writer = new PooledBufferWriter();
        write(writer);
        return writer.WrittenSpan.ToArray();
    }

    public static byte[] Encode<TFrame>(TFrame frame)
        where TFrame : struct, IOutboundFrame
    {
        using var writer = new PooledBufferWriter();
        frame.Write(writer);
        return writer.WrittenSpan.ToArray();
    }

    public static byte[] Frame(
        byte type,
        ushort channel,
        ReadOnlySpan<byte> payload)
    {
        using var writer = new PooledBufferWriter();
        var start = writer.BeginFrame(type, channel);
        writer.WriteBytes(payload);
        writer.EndFrame(start);
        return writer.WrittenSpan.ToArray();
    }

    public static byte[] Method(
        ushort channel,
        uint method,
        Action<PooledBufferWriter>? arguments = null) =>
        Encode(new MethodFrame(channel, new MethodCall("test", method, WriteArguments: arguments), int.MaxValue));

    /// <summary>Builds the content header and the body frames, with at most <paramref name="partSize"/> bytes each.</summary>
    public static byte[] Content(
        ushort channel,
        byte[] body,
        Amqp091Properties? properties = null,
        ulong sequence = 0,
        int partSize = 100_000) =>
        Write(writer =>
        {
            var start = writer.BeginFrame(FrameTypes.Header, channel);
            writer.WriteUInt16(MethodIds.BasicClass);
            writer.WriteUInt16(0);
            writer.WriteUInt64((ulong)body.Length);
            PropertiesCodec.Write(writer, properties, sequence);
            writer.EndFrame(start);
            for (var position = 0; position < body.Length; position += partSize)
            {
                start = writer.BeginFrame(FrameTypes.Body, channel);
                writer.WriteBytes(body.AsSpan(position, Math.Min(partSize, body.Length - position)));
                writer.EndFrame(start);
            }
        });

    public static byte[] Delivery(
        ushort channel,
        string consumerTag,
        ulong deliveryTag,
        byte[] body,
        Amqp091Properties? properties = null,
        int partSize = 100_000) =>
    [
        .. Method(
            channel,
            MethodIds.BasicDeliver,
            writer =>
            {
                writer.WriteShortString(consumerTag);
                writer.WriteUInt64(deliveryTag);
                writer.WriteBits(false);
                writer.WriteShortString("exchange");
                writer.WriteShortString("key");
            }),
        .. Content(channel, body, properties, partSize: partSize),
    ];

    public static byte[] GetOk(
        ushort channel,
        ulong deliveryTag,
        byte[] body,
        uint messageCount = 0) =>
    [
        .. Method(
            channel,
            MethodIds.BasicGetOk,
            writer =>
            {
                writer.WriteUInt64(deliveryTag);
                writer.WriteBits(true);
                writer.WriteShortString("exchange");
                writer.WriteShortString("key");
                writer.WriteUInt32(messageCount);
            }),
        .. Content(channel, body),
    ];

    public static byte[] Close(
        ushort channel,
        ushort code,
        string text,
        uint method = 0) =>
        Method(
            channel,
            channel == 0 ? MethodIds.ConnectionClose : MethodIds.ChannelClose,
            writer =>
            {
                writer.WriteUInt16(code);
                writer.WriteShortString(text);
                writer.WriteUInt32(method);
            });

    public static byte[] Answer(
        ushort channel,
        bool isAccepted,
        ulong sequence,
        bool multiple = false) =>
        Method(
            channel,
            isAccepted ? MethodIds.BasicAck : MethodIds.BasicNack,
            writer =>
            {
                writer.WriteUInt64(sequence);
                writer.WriteBits(multiple);
            });

    /// <summary>Builds a <c>basic.return</c> for a published message.</summary>
    public static byte[] Return(BrokerMessage message) =>
    [
        .. Method(
            message.Channel,
            MethodIds.BasicReturn,
            writer =>
            {
                writer.WriteUInt16(312);
                writer.WriteShortString("NO_ROUTE");
                writer.WriteShortString(message.Exchange);
                writer.WriteShortString(message.RoutingKey);
            }),
        .. Frame(FrameTypes.Header, message.Channel, message.Header),
        .. message.Body.Length == 0 ? [] : Frame(FrameTypes.Body, message.Channel, message.Body),
    ];
}
