using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>A coalesced group of settled entries for one <see cref="PendingPublish"/> instance.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct SettledPublish
{
    public SettledPublish(
        PendingPublish publish,
        long generation,
        int count)
    {
        Publish = publish;
        Generation = generation;
        Count = count;
    }

    public PendingPublish Publish { get; }

    public long Generation { get; }

    public int Count { get; }
}
