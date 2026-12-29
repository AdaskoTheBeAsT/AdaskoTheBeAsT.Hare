using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>
/// A message to send: either all sections in encoded form, or only a body, which gets its section header while it is
/// copied into the output buffer.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct OutboundMessage
{
    /// <summary>The largest section header of a body.</summary>
    public const int MaximumPrefixLength = 8;

    private const int ShortPrefixLength = 5;
    private const byte DataDescriptor = 0x75;
    private const byte Binary8 = 0xa0;
    private const byte Binary32 = 0xb0;

    private OutboundMessage(
        ReadOnlyMemory<byte> content,
        bool isBody)
    {
        Content = content;
        if (isBody)
        {
            PrefixLength = content.Length <= byte.MaxValue ? ShortPrefixLength : MaximumPrefixLength;
        }
    }

    public ReadOnlyMemory<byte> Content { get; }

    /// <summary>Gets the length of the section header that <see cref="WritePrefix"/> writes.</summary>
    public int PrefixLength { get; }

    public long Length => (long)PrefixLength + Content.Length;

    public static OutboundMessage FromBody(ReadOnlyMemory<byte> body) => new(body, isBody: true);

    public static OutboundMessage FromEncoded(ReadOnlyMemory<byte> encoded) => new(encoded, isBody: false);

    /// <summary>Returns the same message with its content in another place.</summary>
    public OutboundMessage WithContent(ReadOnlyMemory<byte> content) => new(content, isBody: PrefixLength > 0);

    /// <summary>Writes the section header of a body. It has <see cref="PrefixLength"/> bytes.</summary>
    public void WritePrefix(Span<byte> destination)
    {
        if (PrefixLength == 0)
        {
            return;
        }

        destination[0] = FrameWriter.Described;
        destination[1] = FrameWriter.SmallULong;
        destination[2] = DataDescriptor;
        if (PrefixLength == ShortPrefixLength)
        {
            destination[3] = Binary8;
            destination[4] = (byte)Content.Length;
        }
        else
        {
            destination[3] = Binary32;
            BinaryPrimitives.WriteInt32BigEndian(destination[4..], Content.Length);
        }
    }
}
