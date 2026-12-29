using System;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Core.Buffers;

/// <summary>One complete frame inside a <see cref="ReceiveBlock"/>, header included.</summary>
/// <remarks>
/// The data is valid until the protocol finishes handling the frame. Code that needs it longer retains
/// <see cref="Block"/> first and releases it exactly once afterwards.
/// </remarks>
[StructLayout(LayoutKind.Auto)]
public readonly struct ReceivedFrame
{
    public ReceivedFrame(
        ReceiveBlock block,
        int start,
        int length)
    {
        Block = block;
        Start = start;
        Length = length;
    }

    public ReceiveBlock Block { get; }

    public int Start { get; }

    public int Length { get; }

    public ReadOnlySpan<byte> Span => Block.GetSpan(Start, Length);

    public ReadOnlyMemory<byte> Memory => Block.GetMemory(Start, Length);
}
