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
    /// <summary>More than the frame header and the standard 6-field performative ever need.</summary>
    public const int Overhead = 40;

    private const int StandardFieldCount = 6;
    private const int StateFieldCount = 8;
    private const int ResumeFieldCount = 9;
    private const int ExtraStateOverhead = 64;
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

    /// <summary>Gets an explicit delivery tag, or empty to derive it from <see cref="DeliveryId"/>.</summary>
    public ReadOnlyMemory<byte> DeliveryTag { get; init; }

    /// <summary>Gets the transaction identifier to attach as <c>transactional-state</c>, if any.</summary>
    public ReadOnlyMemory<byte> TransactionId { get; init; }

    /// <summary>Gets a value indicating whether this transfer resumes an unsettled delivery.</summary>
    public bool IsResumed { get; init; }

    /// <summary>Gets an optional non-transactional delivery state (such as <c>received</c>) for the first frame.</summary>
    public DeliveryState? State { get; init; }

    private bool HasCustomFields => !DeliveryTag.IsEmpty || !TransactionId.IsEmpty || IsResumed || State is not null;

    /// <summary>Returns the number of message bytes that fit into one standard frame.</summary>
    public static int GetCapacity(int maxFrameSize) => maxFrameSize - Overhead;

    /// <summary>Returns the number of message bytes that fit into one frame with extra transfer fields.</summary>
    public static int GetCapacity(
        int maxFrameSize,
        int deliveryTagLength,
        int transactionIdLength,
        bool hasState) =>
        Math.Max(
            1,
            maxFrameSize - Overhead - deliveryTagLength - transactionIdLength - (hasState ? ExtraStateOverhead : 0));

    /// <summary>Returns the number of frames for <paramref name="length"/> message bytes.</summary>
    public static long CountFrames(
        long length,
        int maxFrameSize)
    {
        var capacity = GetCapacity(maxFrameSize);
        return Math.Max(1, (length + capacity - 1) / capacity);
    }

    /// <summary>Returns the number of frames for <paramref name="length"/> message bytes with custom transfer fields.</summary>
    public static long CountFrames(
        long length,
        int maxFrameSize,
        int deliveryTagLength,
        int transactionIdLength,
        bool hasState)
    {
        var capacity = GetCapacity(maxFrameSize, deliveryTagLength, transactionIdLength, hasState);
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
        destination[13] = StandardFieldCount;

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
        var capacity = HasCustomFields
            ? GetCapacity(
                MaxFrameSize,
                DeliveryTag.Length,
                TransactionId.Length,
                State is not null || !TransactionId.IsEmpty)
            : GetCapacity(MaxFrameSize);
        if (!HasCustomFields
            && Offset == 0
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
            var count = (int)Math.Min(capacity, Math.Max(0, Message.Length - offset));
            var frame = FrameWriter.Begin(writer, Channel);
            WritePerformative(writer, isFirst: i == 0 && Offset == 0, hasMore: offset + count < Message.Length);
            if (count > 0)
            {
                WritePayload(writer, prefix, offset, count);
            }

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
        var hasTxn = !TransactionId.IsEmpty;
        var hasFirstState = isFirst && State is not null;
        if (!HasCustomFields)
        {
            WriteStandardPerformative(writer, isFirst, hasMore);
            return;
        }

        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Transfer);
        AmqpWriter.WriteUInt32(writer, Handle);
        WriteIdentityFields(writer, isFirst);
        AmqpWriter.WriteBoolean(writer, IsSettled);
        AmqpWriter.WriteBoolean(writer, hasMore);
        if (!hasTxn
            && !hasFirstState
            && !IsResumed)
        {
            AmqpWriter.EndCompound(writer, list, StandardFieldCount);
            return;
        }

        AmqpWriter.WriteNull(writer);
        WriteStateField(writer, hasTxn, hasFirstState);
        if (!IsResumed)
        {
            AmqpWriter.EndCompound(writer, list, StateFieldCount);
            return;
        }

        AmqpWriter.WriteBoolean(writer, value: true);
        AmqpWriter.EndCompound(writer, list, ResumeFieldCount);
    }

    private void WriteStandardPerformative(
        PooledBufferWriter writer,
        bool isFirst,
        bool hasMore)
    {
        AmqpWriter.WriteDescriptor(writer, PerformativeCode.Transfer);
        writer.WriteByte(FrameWriter.List8);
        var sizePosition = writer.Reserve(1);
        writer.WriteByte(StandardFieldCount);
        AmqpWriter.WriteUInt32(writer, Handle);
        WriteIdentityFields(writer, isFirst);
        AmqpWriter.WriteBoolean(writer, IsSettled);
        AmqpWriter.WriteBoolean(writer, hasMore);
        writer.PatchByte(sizePosition, (byte)(writer.WrittenCount - sizePosition - 1));
    }

    private void WriteIdentityFields(
        PooledBufferWriter writer,
        bool isFirst)
    {
        if (!isFirst)
        {
            FrameWriter.WriteNulls(writer, count: 3);
            return;
        }

        AmqpWriter.WriteUInt32(writer, DeliveryId);
        if (!DeliveryTag.IsEmpty)
        {
            AmqpWriter.WriteBinary(writer, DeliveryTag.Span);
        }
        else
        {
            Span<byte> tag = stackalloc byte[sizeof(uint)];
            BinaryPrimitives.WriteUInt32BigEndian(tag, DeliveryId);
            AmqpWriter.WriteBinary(writer, tag);
        }

        AmqpWriter.WriteUInt32(writer, value: 0);
    }

    private void WriteStateField(
        PooledBufferWriter writer,
        bool hasTxn,
        bool hasFirstState)
    {
        if (hasTxn)
        {
            var txn = FrameWriter.BeginPerformative(writer, PerformativeCode.TransactionalState);
            AmqpWriter.WriteBinary(writer, TransactionId.Span);
            AmqpWriter.EndCompound(writer, txn, itemCount: 1);
        }
        else if (hasFirstState)
        {
            State!.Write(writer);
        }
        else
        {
            AmqpWriter.WriteNull(writer);
        }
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

        if (count > 0)
        {
            writer.WriteBytes(Message.Content.Span.Slice((int)(offset - prefix.Length), count));
        }
    }
}
