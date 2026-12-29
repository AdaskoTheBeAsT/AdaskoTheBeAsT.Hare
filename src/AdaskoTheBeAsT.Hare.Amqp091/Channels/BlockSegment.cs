using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>A part of a <see cref="ReceiveBlock"/> that holds one reference to it.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct BlockSegment
{
    private readonly ReceiveBlock? _block;
    private readonly int _start;
    private readonly int _length;

    /// <summary>Creates a segment that takes over one reference of the caller.</summary>
    public BlockSegment(
        ReceiveBlock block,
        int start,
        int length)
    {
        _block = block;
        _start = start;
        _length = length;
    }

    public ReadOnlyMemory<byte> Memory => _block is null ? default : _block.GetMemory(_start, _length);

    /// <summary>Adds a reference for a part of a received frame.</summary>
    public static BlockSegment Retain(
        ReceivedFrame frame,
        int start,
        int length)
    {
        frame.Block.Retain();
        return new BlockSegment(frame.Block, frame.Start + start, length);
    }

    public void Release() => _block?.Release();
}
