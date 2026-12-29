using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct CommandVersionRange(
    ushort Key,
    ushort Minimum,
    ushort Maximum);
