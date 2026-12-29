using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>One or more consecutive transfer frames of one message.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct TransferFrame : IOutboundFrame
{
    /// <summary>More than the frame header and the performative ever need.</summary>
    public const int Overhead = 40;

    private const int FieldCount = 6;
    private const byte DataOffset = 2;
    private const byte UInt0 = 0x43;
    private const byte SmallUInt = 0x52;
    private const byte Binary8 = 0xa0;

    public required ushort Channel { get; init; }

    public required uint Handle { get; init; }

    public required uint DeliveryId { get; init; }

    public required bool IsSettled { get; init; }

    public required OutboundMessage Message { get; init; }

    /// <summary>Gets the number of message bytes that earlier frames carried.</summary>
    public required long Offset { get; init; }

    public required int FrameCount { get; init; }

    public required int MaxFrameSize { get; init; }

    /// <summary>Returns the number of message bytes that fit into one frame.</summary>
    public static int GetCapacity(int maxFrameSize) => maxFrameSize - Overhead;

    /// <summary>Returns the number of frames for <paramref name="length"/> message bytes.</summary>
    public static long CountFrames(
        long length,
        int maxFrameSize)
    {
        var capacity = GetCapacity(maxFrameSize);
        return Math.Max(1, (length + capacity - 1) / capacity);
    }

    /// <summary>Writes one complete single-frame transfer directly into <paramref name="destination"/>.</summary>
    public static int WriteSingleFrame(
        Span<byte> destination,
        ushort channel,
        uint handle,
        uint deliveryId,
        bool isSettled,
        in OutboundMessage message)
    {
        destination[4] = DataOffset;
        destination[5] = InboundFrame.AmqpType;
        BinaryPrimitives.WriteUInt16BigEndian(destination[6..], channel);
        destination[8] = FrameWriter.Described;
        destination[9] = FrameWriter.SmallULong;
        destination[10] = (byte)PerformativeCode.Transfer;
        destination[11] = FrameWriter.List8;
        destination[13] = FieldCount;

        var position = 14;
        position += WriteUInt32(destination[position..], handle);
        position += WriteUInt32(destination[position..], deliveryId);
        destination[position++] = Binary8;
        destination[position++] = sizeof(uint);
        BinaryPrimitives.WriteUInt32BigEndian(destination[position..], deliveryId);
        position += sizeof(uint);
        destination[position++] = UInt0;
        destination[position++] = isSettled ? FrameWriter.True : FrameWriter.False;
        destination[position++] = FrameWriter.False;
        destination[12] = (byte)(position - 13);

        if (message.PrefixLength > 0)
        {
            message.WritePrefix(destination[position..]);
            position += message.PrefixLength;
        }

        message.Content.Span.CopyTo(destination[position..]);
        position += message.Content.Length;
        BinaryPrimitives.WriteUInt32BigEndian(destination, (uint)position);
        return position;
    }

    public void Write(PooledBufferWriter writer)
    {
        var capacity = GetCapacity(MaxFrameSize);
        if (Offset == 0
            && FrameCount == 1
            && Message.Length <= capacity)
        {
            var message = Message;
            var destination = writer.GetSpan(Overhead + (int)message.Length);
            writer.Advance(WriteSingleFrame(destination, Channel, Handle, DeliveryId, IsSettled, in message));
            return;
        }

        Span<byte> prefix = stackalloc byte[OutboundMessage.MaximumPrefixLength];
        Message.WritePrefix(prefix);
        prefix = prefix[..Message.PrefixLength];
        var offset = Offset;
        for (var i = 0; i < FrameCount; i++)
        {
            var count = (int)Math.Min(capacity, Message.Length - offset);
            var frame = FrameWriter.Begin(writer, Channel);
            WritePerformative(writer, isFirst: offset == 0, hasMore: offset + count < Message.Length);
            WritePayload(writer, prefix, offset, count);
            FrameWriter.End(writer, frame);
            offset += count;
        }
    }

    private static int WriteUInt32(
        Span<byte> destination,
        uint value)
    {
        switch (value)
        {
            case 0:
                destination[0] = UInt0;
                return 1;
            case <= byte.MaxValue:
                destination[0] = SmallUInt;
                destination[1] = (byte)value;
                return 2;
            default:
                destination[0] = FrameWriter.UInt32;
                BinaryPrimitives.WriteUInt32BigEndian(destination[1..], value);
                return 5;
        }
    }

    private void WritePerformative(
        PooledBufferWriter writer,
        bool isFirst,
        bool hasMore)
    {
        AmqpWriter.WriteDescriptor(writer, PerformativeCode.Transfer);
        writer.WriteByte(FrameWriter.List8);
        var sizePosition = writer.Reserve(1);
        writer.WriteByte(FieldCount);
        AmqpWriter.WriteUInt32(writer, Handle);
        if (isFirst)
        {
            AmqpWriter.WriteUInt32(writer, DeliveryId);
            Span<byte> tag = stackalloc byte[sizeof(uint)];
            System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(tag, DeliveryId);
            AmqpWriter.WriteBinary(writer, tag);
            AmqpWriter.WriteUInt32(writer, value: 0);
        }
        else
        {
            FrameWriter.WriteNulls(writer, count: 3);
        }

        AmqpWriter.WriteBoolean(writer, IsSettled);
        AmqpWriter.WriteBoolean(writer, hasMore);
        writer.PatchByte(sizePosition, (byte)(writer.WrittenCount - sizePosition - 1));
    }

    private void WritePayload(
        PooledBufferWriter writer,
        ReadOnlySpan<byte> prefix,
        long offset,
        int count)
    {
        if (offset < prefix.Length)
        {
            var part = prefix[(int)offset..];
            part = part[..Math.Min(part.Length, count)];
            writer.WriteBytes(part);
            offset += part.Length;
            count -= part.Length;
        }

        writer.WriteBytes(Message.Content.Span.Slice((int)(offset - prefix.Length), count));
    }
}
