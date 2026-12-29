using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>A slice of plain message bodies exposed as an <see cref="IOutboundMessageBatch"/>.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct BodyMessageBatch : IOutboundMessageBatch
{
    private readonly ReadOnlyMemory<byte>[]? _array;
    private readonly IReadOnlyList<ReadOnlyMemory<byte>> _list;
    private readonly int _start;

    public BodyMessageBatch(
        IReadOnlyList<ReadOnlyMemory<byte>> bodies,
        int start,
        int count)
    {
        _array = bodies as ReadOnlyMemory<byte>[];
        _list = bodies;
        _start = start;
        Count = count;
    }

    public int Count { get; }

    public OutboundMessage Get(int index) =>
        OutboundMessage.FromBody(
            _array is not null ? _array[_start + index] : _list[_start + index]);
}
