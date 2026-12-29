using System;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>A slice of pre-encoded AMQP messages stored consecutively in one buffer.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct EncodedMessageBatch : IOutboundMessageBatch
{
    private readonly ReadOnlyMemory<byte> _encoded;
    private readonly ReadOnlySpan<int> _offsets;

    public EncodedMessageBatch(
        ReadOnlyMemory<byte> encoded,
        ReadOnlySpan<int> offsets)
    {
        _encoded = encoded;
        _offsets = offsets;
    }

    public int Count => _offsets.Length - 1;

    public OutboundMessage Get(int index)
    {
        var start = _offsets[index];
        return OutboundMessage.FromEncoded(_encoded.Slice(start, _offsets[index + 1] - start));
    }
}
