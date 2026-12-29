using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Dynamic-programming state for optimal LZ4 block parsing.</summary>
[StructLayout(LayoutKind.Auto)]
internal struct Lz4OptimalNode
{
    public int Price { get; set; }

    public int LiteralLength { get; set; }

    public int MatchLength { get; set; }

    public ushort Offset { get; set; }
}
