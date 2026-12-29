using System;
using System.Buffers.Binary;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>
/// The method, the header and all body frames of one message. They are written together, because the broker closes
/// the connection when another frame of the same channel gets between them.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct PublishFrame : IOutboundFrame
{
    private const int EmptyHeaderPayloadSize = 14;
    private const int EmptyHeaderFrameSize = FrameTypes.Overhead + EmptyHeaderPayloadSize;

    private const int MaxMethodFrameSize =
        FrameTypes.HeaderSize + sizeof(uint) + sizeof(ushort) + (2 * (1 + byte.MaxValue)) + 2;

    private readonly Amqp091OutgoingMessage _message;
    private readonly ulong _sequence;
    private readonly int _maxFrameSize;
    private readonly ushort _channel;

    /// <summary>Creates the frames of one message.</summary>
    /// <param name="channel">The channel number.</param>
    /// <param name="message">The message.</param>
    /// <param name="sequence">The number for the private header, or zero to send none.</param>
    /// <param name="maxFrameSize">The negotiated size, with the envelope.</param>
    public PublishFrame(
        ushort channel,
        in Amqp091OutgoingMessage message,
        ulong sequence,
        int maxFrameSize)
    {
        _channel = channel;
        _message = message;
        _sequence = sequence;
        _maxFrameSize = maxFrameSize;
    }

    public void Write(PooledBufferWriter writer) =>
        WriteMessage(writer, _channel, in _message, _sequence, _maxFrameSize);

    internal static void WriteMessage(
        PooledBufferWriter writer,
        ushort channel,
        in Amqp091OutgoingMessage message,
        ulong sequence,
        int maxFrameSize)
    {
        var body = message.Body.Span;
        var maxPayload = maxFrameSize - FrameTypes.Overhead;
        if (message.Properties is null
            && sequence == 0
            && body.Length <= maxPayload)
        {
            WriteFastMessage(writer, channel, in message, body);
            return;
        }

        WriteMethod(writer, channel, in message);
        WriteHeader(writer, channel, body.Length, message.Properties, sequence, maxFrameSize);
        WriteBodies(writer, channel, body, maxPayload);
    }

    private static void WriteFastMessage(
        PooledBufferWriter writer,
        ushort channel,
        in Amqp091OutgoingMessage message,
        ReadOnlySpan<byte> body)
    {
        var bodyFrameSize = body.IsEmpty ? 0 : FrameTypes.Overhead + body.Length;
        var span = writer.GetSpan(MaxMethodFrameSize + EmptyHeaderFrameSize + bodyFrameSize);
        var pos = WriteMethodToSpan(span, channel, in message);

        span[pos] = FrameTypes.Header;
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(pos + 1, sizeof(ushort)), channel);
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(pos + 3, sizeof(uint)), EmptyHeaderPayloadSize);
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(pos + 7, sizeof(ushort)), MethodIds.BasicClass);
        span[pos + 9] = 0;
        span[pos + 10] = 0;
        BinaryPrimitives.WriteUInt64BigEndian(span.Slice(pos + 11, sizeof(ulong)), (ulong)body.Length);
        span[pos + 19] = 0;
        span[pos + 20] = 0;
        span[pos + 21] = FrameTypes.End;
        pos += EmptyHeaderFrameSize;

        if (!body.IsEmpty)
        {
            span[pos] = FrameTypes.Body;
            BinaryPrimitives.WriteUInt16BigEndian(span.Slice(pos + 1, sizeof(ushort)), channel);
            BinaryPrimitives.WriteUInt32BigEndian(span.Slice(pos + 3, sizeof(uint)), (uint)body.Length);
            body.CopyTo(span.Slice(pos + FrameTypes.HeaderSize, body.Length));
            span[pos + FrameTypes.HeaderSize + body.Length] = FrameTypes.End;
            pos += bodyFrameSize;
        }

        writer.Advance(pos);
    }

    private static void WriteMethod(
        PooledBufferWriter writer,
        ushort channel,
        in Amqp091OutgoingMessage message)
    {
        var span = writer.GetSpan(MaxMethodFrameSize);
        writer.Advance(WriteMethodToSpan(span, channel, in message));
    }

    private static int WriteMethodToSpan(
        Span<byte> span,
        ushort channel,
        in Amqp091OutgoingMessage message)
    {
        span[0] = FrameTypes.Method;
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(1, sizeof(ushort)), channel);
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(7, sizeof(uint)), MethodIds.BasicPublish);
        span[11] = 0;
        span[12] = 0;
        var pos = 13;
        pos += WriteShortString(span[pos..], message.Exchange);
        pos += WriteShortString(span[pos..], message.RoutingKey);
        span[pos++] = message.Mandatory ? (byte)1 : (byte)0;
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(3, sizeof(uint)), (uint)(pos - FrameTypes.HeaderSize));
        span[pos++] = FrameTypes.End;
        return pos;
    }

    private static int WriteShortString(
        Span<byte> destination,
        string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        if (value.Length == 0)
        {
            destination[0] = 0;
            return 1;
        }

        if (!Encoding.UTF8.TryGetBytes(value, destination.Slice(1, byte.MaxValue), out var length))
        {
            throw new ArgumentException("A name or a short text may have at most 255 bytes in UTF-8.", nameof(value));
        }

        destination[0] = (byte)length;
        return 1 + length;
    }

    private static void WriteHeader(
        PooledBufferWriter writer,
        ushort channel,
        int bodyLength,
        Amqp091Properties? properties,
        ulong sequence,
        int maxFrameSize)
    {
        var start = writer.BeginFrame(FrameTypes.Header, channel);
        writer.WriteUInt16(MethodIds.BasicClass);
        writer.WriteUInt16(0);
        writer.WriteUInt64((ulong)bodyLength);
        PropertiesCodec.Write(writer, properties, sequence);
        writer.EndFrame(start);
        if (writer.WrittenCount - start > maxFrameSize)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The properties of a message must fit into one frame of {maxFrameSize} bytes."));
        }
    }

    private static void WriteBodies(
        PooledBufferWriter writer,
        ushort channel,
        ReadOnlySpan<byte> body,
        int maxPayload)
    {
        while (!body.IsEmpty)
        {
            var part = body[..Math.Min(body.Length, maxPayload)];
            var frameSize = FrameTypes.Overhead + part.Length;
            var span = writer.GetSpan(frameSize);
            span[0] = FrameTypes.Body;
            BinaryPrimitives.WriteUInt16BigEndian(span.Slice(1, sizeof(ushort)), channel);
            BinaryPrimitives.WriteUInt32BigEndian(span.Slice(3, sizeof(uint)), (uint)part.Length);
            part.CopyTo(span.Slice(FrameTypes.HeaderSize, part.Length));
            span[FrameTypes.HeaderSize + part.Length] = FrameTypes.End;
            writer.Advance(frameSize);
            body = body[part.Length..];
        }
    }
}
