using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>An AMQP 1.0 message to send. Streams messages use the same format.</summary>
/// <remarks>The object is encoded before the publish call returns to its caller, so it can be reused afterwards.</remarks>
public sealed class AmqpMessage
{
    private ReadOnlyMemory<byte> _body;
    private AmqpValue _value;

    public AmqpMessage()
    {
    }

    public AmqpMessage(ReadOnlyMemory<byte> body)
    {
        Body = body;
    }

    /// <summary>Gets or sets the delivery settings. Streams ignore them.</summary>
    public AmqpHeader? Header { get; set; }

    public AmqpMap? DeliveryAnnotations { get; set; }

    /// <summary>Gets or sets broker-specific settings such as <c>x-stream-filter-value</c>.</summary>
    public AmqpMap? MessageAnnotations { get; set; }

    public AmqpProperties? Properties { get; set; }

    /// <summary>Gets or sets the headers of the application.</summary>
    public AmqpMap? ApplicationProperties { get; set; }

    /// <summary>Gets the form of the body.</summary>
    public AmqpBodyKind BodyKind { get; private set; } = AmqpBodyKind.Data;

    /// <summary>Gets or sets the body as opaque bytes.</summary>
    public ReadOnlyMemory<byte> Body
    {
        get
        {
            return _body;
        }

        set
        {
            BodyKind = AmqpBodyKind.Data;
            _body = value;
            _value = default;
        }
    }

    /// <summary>Gets or sets the body as one typed value, which replaces <see cref="Body"/>.</summary>
    public AmqpValue ValueBody
    {
        get
        {
            return _value;
        }

        set
        {
            BodyKind = AmqpBodyKind.Value;
            _value = value;
            _body = default;
        }
    }

    /// <summary>Gets the exact encoded byte length of a Data-only message for a body of <paramref name="bodyLength"/> bytes.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int GetDataLength(int bodyLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bodyLength);
        return checked(3 + (bodyLength <= byte.MaxValue ? 2 : 5) + bodyLength);
    }

    /// <summary>Encodes a Data-only message directly into <paramref name="destination"/> and returns the bytes written.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int WriteData(
        Span<byte> destination,
        ReadOnlySpan<byte> body)
    {
        var bodyLength = body.Length;
        destination[0] = AmqpFormatCode.Described;
        destination[1] = AmqpFormatCode.SmallULong;
        destination[2] = (byte)AmqpDescriptors.Data;
        if (bodyLength <= byte.MaxValue)
        {
            destination[3] = AmqpFormatCode.Binary8;
            destination[4] = (byte)bodyLength;
            body.CopyTo(destination[5..]);
            return 5 + bodyLength;
        }

        destination[3] = AmqpFormatCode.Binary32;
        BinaryPrimitives.WriteUInt32BigEndian(destination[4..], (uint)bodyLength);
        body.CopyTo(destination[8..]);
        return 8 + bodyLength;
    }

    /// <summary>Encodes a message that has only a body.</summary>
    public static void WriteData(
        PooledBufferWriter writer,
        ReadOnlySpan<byte> body)
    {
        ArgumentNullException.ThrowIfNull(writer);
        var length = GetDataLength(body.Length);
        var written = WriteData(writer.GetSpan(length), body);
        writer.Advance(written);
    }

    public void Write(PooledBufferWriter writer)
    {
        ArgumentNullException.ThrowIfNull(writer);
        Header?.Write(writer);
        WriteSection(writer, AmqpDescriptors.DeliveryAnnotations, DeliveryAnnotations, symbolKeys: true);
        WriteSection(writer, AmqpDescriptors.MessageAnnotations, MessageAnnotations, symbolKeys: true);
        Properties?.Write(writer);
        WriteSection(writer, AmqpDescriptors.ApplicationProperties, ApplicationProperties, symbolKeys: false);
        if (BodyKind == AmqpBodyKind.Value)
        {
            AmqpWriter.WriteDescriptor(writer, AmqpDescriptors.Value);
            AmqpWriter.WriteValue(writer, _value);
        }
        else
        {
            WriteData(writer, _body.Span);
        }
    }

    private static void WriteSection(
        PooledBufferWriter writer,
        ulong descriptor,
        AmqpMap? map,
        bool symbolKeys)
    {
        if (map is not { Count: > 0 })
        {
            return;
        }

        AmqpWriter.WriteDescriptor(writer, descriptor);
        if (symbolKeys)
        {
            AmqpWriter.WriteSymbolKeyedMap(writer, map);
        }
        else
        {
            AmqpWriter.WriteMap(writer, map);
        }
    }
}
