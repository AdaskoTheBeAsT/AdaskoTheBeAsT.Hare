using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Core.Threading;

/// <summary>One place in a <see cref="PublishWindow"/>. An entry without an operation was already answered.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct PublishWindowEntry
{
    public PublishWindowEntry(
        ulong key,
        PendingPublish? publish,
        long generation)
    {
        Key = key;
        Publish = publish;
        Generation = generation;
    }

    public ulong Key { get; }

    public PendingPublish? Publish { get; }

    public long Generation { get; }
}
