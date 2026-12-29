using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>The standard properties of an AMQP 1.0 message.</summary>
public sealed class AmqpProperties
{
    private const int FieldCount = 13;

    /// <summary>Gets or sets the message id: a string, a GUID, an unsigned long or binary data.</summary>
    public AmqpValue MessageId { get; set; }

    public ReadOnlyMemory<byte> UserId { get; set; }

    public string? To { get; set; }

    public string? Subject { get; set; }

    public string? ReplyTo { get; set; }

    /// <summary>Gets or sets the correlation id: a string, a GUID, an unsigned long or binary data.</summary>
    public AmqpValue CorrelationId { get; set; }

    public string? ContentType { get; set; }

    public string? ContentEncoding { get; set; }

    public DateTimeOffset? AbsoluteExpiryTime { get; set; }

    public DateTimeOffset? CreationTime { get; set; }

    public string? GroupId { get; set; }

    public uint? GroupSequence { get; set; }

    public string? ReplyToGroupId { get; set; }

    internal static AmqpProperties Read(ref AmqpReader reader)
    {
        var items = reader.ReadList(out var count);
        var properties = new AmqpProperties();
        for (var field = 0; field < Math.Min(count, FieldCount); field++)
        {
            if (!items.TryReadNull())
            {
                properties.ReadField(ref items, field);
            }
        }

        return properties;
    }

    internal void Write(PooledBufferWriter writer)
    {
        AmqpWriter.WriteDescriptor(writer, AmqpDescriptors.Properties);
        var start = AmqpWriter.BeginList(writer);
        var count = CountFields();
        for (var field = 0; field < count; field++)
        {
            WriteField(writer, field);
        }

        AmqpWriter.EndCompound(writer, start, count);
    }

    private static void WriteTime(
        PooledBufferWriter writer,
        DateTimeOffset? value)
    {
        if (value is { } time)
        {
            AmqpWriter.WriteTimestamp(writer, time.ToUnixTimeMilliseconds());
        }
        else
        {
            AmqpWriter.WriteNull(writer);
        }
    }

    /// <summary>Returns the number of fields up to the last one that is set, because trailing nulls can be left out.</summary>
    private int CountFields()
    {
        ReadOnlySpan<bool> isSet =
        [
            !MessageId.IsNull, !UserId.IsEmpty, To is not null, Subject is not null, ReplyTo is not null,
            !CorrelationId.IsNull, ContentType is not null, ContentEncoding is not null,
            AbsoluteExpiryTime is not null, CreationTime is not null, GroupId is not null,
            GroupSequence is not null, ReplyToGroupId is not null,
        ];
        return isSet.LastIndexOf(value: true) + 1;
    }

    private void WriteField(
        PooledBufferWriter writer,
        int field)
    {
        switch (field)
        {
            case 0:
                AmqpWriter.WriteValue(writer, MessageId);
                break;
            case 1 when UserId.IsEmpty:
                AmqpWriter.WriteNull(writer);
                break;
            case 1:
                AmqpWriter.WriteBinary(writer, UserId.Span);
                break;
            case 2:
                AmqpWriter.WriteString(writer, To);
                break;
            case 3:
                AmqpWriter.WriteString(writer, Subject);
                break;
            case 4:
                AmqpWriter.WriteString(writer, ReplyTo);
                break;
            case 5:
                AmqpWriter.WriteValue(writer, CorrelationId);
                break;
            case 6:
                AmqpWriter.WriteSymbol(writer, ContentType);
                break;
            case 7:
                AmqpWriter.WriteSymbol(writer, ContentEncoding);
                break;
            case 8:
                WriteTime(writer, AbsoluteExpiryTime);
                break;
            case 9:
                WriteTime(writer, CreationTime);
                break;
            case 10:
                AmqpWriter.WriteString(writer, GroupId);
                break;
            case 11 when GroupSequence is { } sequence:
                AmqpWriter.WriteUInt32(writer, sequence);
                break;
            case 11:
                AmqpWriter.WriteNull(writer);
                break;
            default:
                AmqpWriter.WriteString(writer, ReplyToGroupId);
                break;
        }
    }

    private void ReadField(
        ref AmqpReader items,
        int field)
    {
        switch (field)
        {
            case 0:
                MessageId = items.ReadValue();
                break;
            case 1:
                UserId = items.ReadBinary().ToArray();
                break;
            case 2:
                To = items.ReadText();
                break;
            case 3:
                Subject = items.ReadText();
                break;
            case 4:
                ReplyTo = items.ReadText();
                break;
            case 5:
                CorrelationId = items.ReadValue();
                break;
            case 6:
                ContentType = items.ReadText();
                break;
            case 7:
                ContentEncoding = items.ReadText();
                break;
            case 8:
                AbsoluteExpiryTime = AmqpValue.FromUnixMilliseconds(items.ReadTimestamp()).AsTimestamp();
                break;
            case 9:
                CreationTime = AmqpValue.FromUnixMilliseconds(items.ReadTimestamp()).AsTimestamp();
                break;
            case 10:
                GroupId = items.ReadText();
                break;
            case 11:
                GroupSequence = items.ReadUInt32();
                break;
            default:
                ReplyToGroupId = items.ReadText();
                break;
        }
    }
}
