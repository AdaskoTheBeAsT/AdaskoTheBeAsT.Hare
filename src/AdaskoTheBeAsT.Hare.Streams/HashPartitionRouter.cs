using System;
using System.Buffers;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Chooses the partition by the MurmurHash3 of the routing key, like the stream clients for other languages do. The same
/// key always goes to the same partition as long as the number of partitions does not change.
/// </summary>
public sealed class HashPartitionRouter : IPartitionRouter
{
    private const uint Seed = 104729;
    private const int MaxStackBytes = 256;

    public ValueTask<ReadOnlyMemory<string>> RouteAsync(
        PartitionRoutingContext context,
        CancellationToken cancellationToken)
    {
        var index = Hash(context.RoutingKey) % (uint)context.Partitions.Length;
        return ValueTask.FromResult(context.Partitions.Slice((int)index, 1));
    }

    private static uint Hash(string routingKey)
    {
        var maximum = Encoding.UTF8.GetMaxByteCount(routingKey.Length);
        if (maximum <= MaxStackBytes)
        {
            Span<byte> buffer = stackalloc byte[MaxStackBytes];
            return MurmurHash3.Compute(buffer[..Encoding.UTF8.GetBytes(routingKey, buffer)], Seed);
        }

        var rented = ArrayPool<byte>.Shared.Rent(maximum);
        try
        {
            return MurmurHash3.Compute(rented.AsSpan(0, Encoding.UTF8.GetBytes(routingKey, rented)), Seed);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
