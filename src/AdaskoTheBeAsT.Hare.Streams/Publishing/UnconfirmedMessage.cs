using System;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>An encoded message in a pooled array.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct UnconfirmedMessage(
    byte[] Array,
    int Length,
    ushort Version)
{
    public EncodedContent Content => new(Array.AsMemory(0, Length), Version);
}
