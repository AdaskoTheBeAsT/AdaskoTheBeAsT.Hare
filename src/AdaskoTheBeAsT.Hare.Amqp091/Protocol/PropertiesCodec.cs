using System;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>
/// Encodes and decodes the properties in a content header. It also handles the private header that connects a
/// returned message with its publish. Applications never see that header.
/// </summary>
internal static class PropertiesCodec
{
    public const string SequenceHeader = "x-hare-seq";

    private const ushort ContentTypeFlag = 1 << 15;
    private const ushort ContentEncodingFlag = 1 << 14;
    private const ushort HeadersFlag = 1 << 13;
    private const ushort DeliveryModeFlag = 1 << 12;
    private const ushort PriorityFlag = 1 << 11;
    private const ushort CorrelationIdFlag = 1 << 10;
    private const ushort ReplyToFlag = 1 << 9;
    private const ushort ExpirationFlag = 1 << 8;
    private const ushort MessageIdFlag = 1 << 7;
    private const ushort TimestampFlag = 1 << 6;
    private const ushort TypeFlag = 1 << 5;
    private const ushort UserIdFlag = 1 << 4;
    private const ushort AppIdFlag = 1 << 3;
    private const ushort ClusterIdFlag = 1 << 2;
    private const ushort UnknownFlags = 0b11;

    /// <summary>Writes the flags and the properties.</summary>
    /// <param name="writer">The output.</param>
    /// <param name="properties">The properties of the application.</param>
    /// <param name="sequence">The number to send in the private header, or zero for none.</param>
    public static void Write(
        PooledBufferWriter writer,
        Amqp091Properties? properties,
        ulong sequence)
    {
        if (properties is null
            && sequence == 0)
        {
            writer.WriteUInt16(0);
            return;
        }

        var flagsPosition = writer.Reserve(sizeof(ushort));
        var flags = 0;
        flags |= WriteText(writer, properties?.ContentType, ContentTypeFlag);
        flags |= WriteText(writer, properties?.ContentEncoding, ContentEncodingFlag);
        flags |= WriteHeaders(writer, properties?.Headers, sequence);
        flags |= WriteOctet(writer, properties?.DeliveryMode, DeliveryModeFlag);
        flags |= WriteOctet(writer, properties?.Priority, PriorityFlag);
        flags |= WriteText(writer, properties?.CorrelationId, CorrelationIdFlag);
        flags |= WriteText(writer, properties?.ReplyTo, ReplyToFlag);
        flags |= WriteText(writer, properties?.Expiration, ExpirationFlag);
        flags |= WriteText(writer, properties?.MessageId, MessageIdFlag);
        if (properties?.UnixTimestamp is { } timestamp)
        {
            writer.WriteInt64(timestamp);
            flags |= TimestampFlag;
        }

        flags |= WriteText(writer, properties?.Type, TypeFlag);
        flags |= WriteText(writer, properties?.UserId, UserIdFlag);
        flags |= WriteText(writer, properties?.AppId, AppIdFlag);
        flags |= WriteText(writer, properties?.ClusterId, ClusterIdFlag);
        writer.PatchUInt16(flagsPosition, (ushort)flags);
    }

    public static Amqp091Properties Read(ReadOnlySpan<byte> data) => Read(data, out _);

    /// <summary>Reads the properties and the number in the private header, which is zero when there is none.</summary>
    public static Amqp091Properties Read(
        ReadOnlySpan<byte> data,
        out ulong sequence)
    {
        var reader = new WireReader(data);
        var flags = reader.ReadUInt16();
        if ((flags & UnknownFlags) != 0)
        {
            throw new HareProtocolException("The broker sent a content header with unknown properties.");
        }

        return new Amqp091Properties
        {
            ContentType = ReadText(ref reader, flags, ContentTypeFlag),
            ContentEncoding = ReadText(ref reader, flags, ContentEncodingFlag),
            Headers = ReadHeaders(ref reader, flags, out sequence),
            DeliveryMode = (flags & DeliveryModeFlag) != 0 ? reader.ReadByte() : null,
            Priority = (flags & PriorityFlag) != 0 ? reader.ReadByte() : null,
            CorrelationId = ReadText(ref reader, flags, CorrelationIdFlag),
            ReplyTo = ReadText(ref reader, flags, ReplyToFlag),
            Expiration = ReadText(ref reader, flags, ExpirationFlag),
            MessageId = ReadText(ref reader, flags, MessageIdFlag),
            UnixTimestamp = (flags & TimestampFlag) != 0 ? unchecked((long)reader.ReadUInt64()) : null,
            Type = ReadText(ref reader, flags, TypeFlag),
            UserId = ReadText(ref reader, flags, UserIdFlag),
            AppId = ReadText(ref reader, flags, AppIdFlag),
            ClusterId = ReadText(ref reader, flags, ClusterIdFlag),
        };
    }

    private static ushort WriteText(
        PooledBufferWriter writer,
        string? value,
        ushort flag)
    {
        if (value is null)
        {
            return 0;
        }

        writer.WriteShortString(value);
        return flag;
    }

    private static ushort WriteOctet(
        PooledBufferWriter writer,
        byte? value,
        ushort flag)
    {
        if (value is not { } octet)
        {
            return 0;
        }

        writer.WriteByte(octet);
        return flag;
    }

    private static ushort WriteHeaders(
        PooledBufferWriter writer,
        AmqpMap? headers,
        ulong sequence)
    {
        if (headers is null
            && sequence == 0)
        {
            return 0;
        }

        var start = writer.Reserve(sizeof(uint));
        if (headers is not null)
        {
            // A message that was consumed with another client and is published again can already have the header.
            FieldTableWriter.WriteEntries(writer, headers, depth: 0, SequenceHeader);
        }

        if (sequence != 0)
        {
            writer.WriteShortString(SequenceHeader);
            FieldTableWriter.WriteValue(writer, AmqpValue.FromInt64(unchecked((long)sequence)), depth: 0);
        }

        FieldTableWriter.PatchLength(writer, start);
        return HeadersFlag;
    }

    private static string? ReadText(
        ref WireReader reader,
        ushort flags,
        ushort flag) =>
        (flags & flag) != 0 ? reader.ReadShortString() : null;

    private static AmqpMap? ReadHeaders(
        ref WireReader reader,
        ushort flags,
        out ulong sequence)
    {
        sequence = 0;
        if ((flags & HeadersFlag) == 0)
        {
            return null;
        }

        var headers = FieldTableReader.ReadTable(ref reader);
        if (!headers.TryGetValue(SequenceHeader, out var value))
        {
            return headers;
        }

        if (value.TryGetInt64(out var number)
            && number > 0)
        {
            sequence = (ulong)number;
        }

        headers.Remove(SequenceHeader);
        return headers.Count == 0 ? null : headers;
    }
}
