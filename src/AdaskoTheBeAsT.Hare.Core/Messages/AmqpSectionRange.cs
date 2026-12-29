using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>The position of a message section, after its descriptor. A length of zero means that it is absent.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct AmqpSectionRange(
    int Start,
    int Length)
{
    public bool IsPresent => Length > 0;
}
