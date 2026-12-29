using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Creates, deletes and describes streams.</summary>
public interface IStreamTopology
{
    /// <summary>Creates a stream. Nothing happens when it already exists with the same settings.</summary>
    Task CreateStreamAsync(
        StreamDefinition definition,
        CancellationToken cancellationToken = default);

    Task DeleteStreamAsync(
        string stream,
        CancellationToken cancellationToken = default);

    Task<bool> StreamExistsAsync(
        string stream,
        CancellationToken cancellationToken = default);

    Task<StreamStatistics> GetStatisticsAsync(
        string stream,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Creates a super stream with its partitions. Nothing happens when it already exists with the same partitions.
    /// </summary>
    Task CreateSuperStreamAsync(
        SuperStreamDefinition definition,
        CancellationToken cancellationToken = default);

    Task DeleteSuperStreamAsync(
        string superStream,
        CancellationToken cancellationToken = default);

    /// <summary>Returns the streams of a super stream in their order.</summary>
    Task<IReadOnlyList<string>> GetPartitionsAsync(
        string superStream,
        CancellationToken cancellationToken = default);

    /// <summary>Returns the partitions whose binding key equals the routing key.</summary>
    Task<IReadOnlyList<string>> GetRouteAsync(
        string superStream,
        string routingKey,
        CancellationToken cancellationToken = default);
}
