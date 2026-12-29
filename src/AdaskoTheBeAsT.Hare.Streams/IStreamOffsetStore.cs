using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>The positions that named consumers stored in the broker.</summary>
public interface IStreamOffsetStore
{
    /// <summary>Returns the stored offset, or <see langword="null"/> when this consumer never stored one.</summary>
    Task<ulong?> QueryOffsetAsync(
        string consumerName,
        string stream,
        CancellationToken cancellationToken = default);

    /// <summary>Stores an offset and waits until the broker has it.</summary>
    Task StoreOffsetAsync(
        string consumerName,
        string stream,
        ulong offset,
        CancellationToken cancellationToken = default);
}
