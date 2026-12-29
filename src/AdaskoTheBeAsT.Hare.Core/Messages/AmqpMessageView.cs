using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>
/// A received AMQP 1.0 message. Finding the sections allocates nothing; a section is decoded only when it is asked for.
/// </summary>
/// <remarks>
/// It points into a receive buffer, so it is valid only until the message handler returns. Use
/// <see cref="ReadOnlyMemory{T}.ToArray"/> to keep a body.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
public readonly struct AmqpMessageView
{
    private readonly AmqpSectionRange _header;
    private readonly AmqpSectionRange _deliveryAnnotations;
    private readonly AmqpSectionRange _messageAnnotations;
    private readonly AmqpSectionRange _properties;
    private readonly AmqpSectionRange _applicationProperties;
    private readonly AmqpSectionRange _body;
    private readonly bool _hasSeveralBodySections;

    private AmqpMessageView(
        ReadOnlyMemory<byte> encoded,
        AmqpSectionRange dataBody)
    {
        Encoded = encoded;
        _body = dataBody;
        BodyKind = AmqpBodyKind.Data;
    }

    private AmqpMessageView(ReadOnlyMemory<byte> encoded)
    {
        Encoded = encoded;
        var body = default(AmqpSectionRange);
        var bodyKind = AmqpBodyKind.None;
        var hasSeveralBodySections = false;
        var reader = new AmqpReader(encoded.Span);
        while (!reader.IsAtEnd)
        {
            var descriptor = reader.ReadDescriptor();
            if (descriptor == AmqpDescriptors.Data)
            {
                var length = reader.ReadBinary().Length;
                RecordBody(
                    AmqpBodyKind.Data,
                    new AmqpSectionRange(reader.Position - length, length),
                    ref body,
                    ref bodyKind,
                    ref hasSeveralBodySections);
                continue;
            }

            var range = SkipSection(ref reader);
            switch (descriptor)
            {
                case AmqpDescriptors.Header:
                    _header = range;
                    break;
                case AmqpDescriptors.DeliveryAnnotations:
                    _deliveryAnnotations = range;
                    break;
                case AmqpDescriptors.MessageAnnotations:
                    _messageAnnotations = range;
                    break;
                case AmqpDescriptors.Properties:
                    _properties = range;
                    break;
                case AmqpDescriptors.ApplicationProperties:
                    _applicationProperties = range;
                    break;
                case AmqpDescriptors.Sequence:
                    RecordBody(AmqpBodyKind.Sequence, range, ref body, ref bodyKind, ref hasSeveralBodySections);
                    break;
                case AmqpDescriptors.Value:
                    RecordBody(AmqpBodyKind.Value, range, ref body, ref bodyKind, ref hasSeveralBodySections);
                    break;
                case AmqpDescriptors.Footer:
                    break;
                default:
                    throw new HareProtocolException($"The AMQP message section 0x{descriptor:x} is not known.");
            }
        }

        _body = body;
        BodyKind = bodyKind;
        _hasSeveralBodySections = hasSeveralBodySections;
    }

    /// <summary>Gets the message as it was received.</summary>
    public ReadOnlyMemory<byte> Encoded { get; }

    public AmqpBodyKind BodyKind { get; }

    /// <summary>
    /// Gets the bytes of a data body without copying them. A body in several sections is joined into a new array. Other
    /// kinds of body return no bytes.
    /// </summary>
    public ReadOnlyMemory<byte> Body
    {
        get
        {
            if (BodyKind != AmqpBodyKind.Data)
            {
                return default;
            }

            return _hasSeveralBodySections
                ? JoinDataSections()
                : Encoded.Slice(_body.Start, _body.Length);
        }
    }

    /// <summary>Gets the typed body, or null when the body has another form.</summary>
    public AmqpValue ValueBody
    {
        get
        {
            if (BodyKind != AmqpBodyKind.Value)
            {
                return default;
            }

            var reader = Open(_body);
            return reader.ReadValue();
        }
    }

    public static AmqpMessageView Parse(ReadOnlyMemory<byte> encoded) =>
        TryMatchSingleDataSection(encoded.Span, out var body)
            ? new AmqpMessageView(encoded, body)
            : new AmqpMessageView(encoded);

    public AmqpHeader? GetHeader()
    {
        if (!_header.IsPresent)
        {
            return null;
        }

        var reader = Open(_header);
        return AmqpHeader.Read(ref reader);
    }

    public AmqpProperties? GetProperties()
    {
        if (!_properties.IsPresent)
        {
            return null;
        }

        var reader = Open(_properties);
        return AmqpProperties.Read(ref reader);
    }

    public AmqpMap? GetApplicationProperties() => GetMap(_applicationProperties);

    public AmqpMap? GetMessageAnnotations() => GetMap(_messageAnnotations);

    public AmqpMap? GetDeliveryAnnotations() => GetMap(_deliveryAnnotations);

    /// <summary>Finds one application property without decoding the others.</summary>
    public bool TryGetApplicationProperty(
        ReadOnlySpan<byte> utf8Name,
        out AmqpValue value)
    {
        if (!_applicationProperties.IsPresent)
        {
            value = default;
            return false;
        }

        return TryFind(_applicationProperties, utf8Name, out value);
    }

    /// <summary>Finds one message annotation without decoding the others.</summary>
    public bool TryGetMessageAnnotation(
        ReadOnlySpan<byte> utf8Name,
        out AmqpValue value)
    {
        if (!_messageAnnotations.IsPresent)
        {
            value = default;
            return false;
        }

        return TryFind(_messageAnnotations, utf8Name, out value);
    }

    /// <summary>Returns every list of a sequence body.</summary>
    public IReadOnlyList<IReadOnlyList<AmqpValue>> GetSequences()
    {
        var sequences = new List<IReadOnlyList<AmqpValue>>();
        if (BodyKind != AmqpBodyKind.Sequence)
        {
            return sequences;
        }

        var reader = new AmqpReader(Encoded.Span);
        while (!reader.IsAtEnd)
        {
            if (reader.ReadDescriptor() == AmqpDescriptors.Sequence)
            {
                sequences.Add(reader.ReadListValue().AsList());
            }
            else
            {
                reader.Skip();
            }
        }

        return sequences;
    }

    private static bool TryMatchSingleDataSection(
        ReadOnlySpan<byte> span,
        out AmqpSectionRange body)
    {
        if (span.Length >= 5
            && span[0] == AmqpFormatCode.Described
            && span[1] == AmqpFormatCode.SmallULong
            && span[2] == (byte)AmqpDescriptors.Data)
        {
            var code = span[3];
            if (code == AmqpFormatCode.Binary8
                && 5 + span[4] == span.Length)
            {
                body = new AmqpSectionRange(5, span[4]);
                return true;
            }

            if (code == AmqpFormatCode.Binary32
                && span.Length >= 8
                && 8L + BinaryPrimitives.ReadUInt32BigEndian(span.Slice(4, sizeof(uint))) == span.Length)
            {
                body = new AmqpSectionRange(8, span.Length - 8);
                return true;
            }
        }

        body = default;
        return false;
    }

    private static AmqpSectionRange SkipSection(ref AmqpReader reader)
    {
        var start = reader.Position;
        reader.Skip();
        return new AmqpSectionRange(start, reader.Position - start);
    }

    private static void RecordBody(
        AmqpBodyKind kind,
        AmqpSectionRange range,
        ref AmqpSectionRange body,
        ref AmqpBodyKind bodyKind,
        ref bool hasSeveralBodySections)
    {
        if (bodyKind != AmqpBodyKind.None)
        {
            hasSeveralBodySections = true;
            return;
        }

        body = range;
        bodyKind = kind;
    }

    private AmqpReader Open(AmqpSectionRange range) => new(Encoded.Span.Slice(range.Start, range.Length));

    private AmqpMap? GetMap(AmqpSectionRange range)
    {
        if (!range.IsPresent)
        {
            return null;
        }

        var reader = Open(range);
        return reader.ReadMapValue();
    }

    private bool TryFind(
        AmqpSectionRange range,
        ReadOnlySpan<byte> utf8Name,
        out AmqpValue value)
    {
        if (range.IsPresent)
        {
            var reader = Open(range);
            var items = reader.ReadMap(out var pairCount);
            for (var i = 0; i < pairCount; i++)
            {
                if (items.ReadTextBytes().SequenceEqual(utf8Name))
                {
                    value = items.ReadValue();
                    return true;
                }

                items.Skip();
            }
        }

        value = default;
        return false;
    }

    private ReadOnlyMemory<byte> JoinDataSections()
    {
        var span = Encoded.Span;
        var total = 0;
        var reader = new AmqpReader(span);
        while (!reader.IsAtEnd)
        {
            if (reader.ReadDescriptor() == AmqpDescriptors.Data)
            {
                total += reader.ReadBinary().Length;
            }
            else
            {
                reader.Skip();
            }
        }

        var joined = new byte[total];
        var position = 0;
        reader = new AmqpReader(span);
        while (!reader.IsAtEnd)
        {
            if (reader.ReadDescriptor() == AmqpDescriptors.Data)
            {
                var section = reader.ReadBinary();
                section.CopyTo(joined.AsSpan(position));
                position += section.Length;
            }
            else
            {
                reader.Skip();
            }
        }

        return joined;
    }
}
