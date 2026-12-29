using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>A complete message in a memory block. Who holds it releases the block exactly once.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct ReceivedMessage
{
    private readonly int _start;
    private readonly int _length;

    public ReceivedMessage(
        ReceiveBlock block,
        int start,
        int length,
        uint deliveryId,
        bool isSettled)
    {
        Block = block;
        _start = start;
        _length = length;
        DeliveryId = deliveryId;
        IsSettled = isSettled;
    }

    public ReceiveBlock Block { get; }

    public uint DeliveryId { get; }

    public bool IsSettled { get; }

    public ReadOnlyMemory<byte> Encoded => Block.GetMemory(_start, _length);
}
