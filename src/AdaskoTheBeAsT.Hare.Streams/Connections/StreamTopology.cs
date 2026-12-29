using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>The requests about streams and offsets, sent on a connection that somebody else supplies.</summary>
internal sealed class StreamTopology
    : IStreamTopology,
        IStreamOffsetStore
{
    private readonly Func<CancellationToken, ValueTask<StreamConnection>> _getConnection;

    public StreamTopology(Func<CancellationToken, ValueTask<StreamConnection>> getConnection)
    {
        _getConnection = getConnection;
    }

    public async Task CreateStreamAsync(
        StreamDefinition definition,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(definition);
        var arguments = definition.ToArguments();
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        await connection.CreateAsync(definition.Name, arguments, cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteStreamAsync(
        string stream,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        await connection.DeleteAsync(stream, cancellationToken).ConfigureAwait(false);
    }

    public async Task<bool> StreamExistsAsync(
        string stream,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        var streams = await connection.GetMetadataAsync([stream], cancellationToken).ConfigureAwait(false);
        var code = streams.GetValueOrDefault(stream)?.Code ?? StreamResponseCode.StreamDoesNotExist;
        return code switch
        {
            StreamResponseCode.Ok or StreamResponseCode.StreamNotAvailable => true,
            StreamResponseCode.StreamDoesNotExist => false,
            _ => throw StreamErrors.Create(code, $"Finding the stream '{stream}'"),
        };
    }

    public async Task<StreamStatistics> GetStatisticsAsync(
        string stream,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        return new StreamStatistics(
            await connection.GetStatisticsAsync(stream, cancellationToken).ConfigureAwait(false));
    }

    public async Task CreateSuperStreamAsync(
        SuperStreamDefinition definition,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(definition);
        var arguments = definition.ToArguments();
        var partitions = definition.Partitions.Select(partition => partition.Stream).ToArray();
        var bindingKeys = definition.Partitions.Select(partition => partition.BindingKey).ToArray();
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        try
        {
            await connection
                .CreateSuperStreamAsync(definition.Name, partitions, bindingKeys, arguments, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (BrokerException exception) when (exception.Code == (int)StreamResponseCode.StreamAlreadyExists)
        {
            // The broker does not say whether the existing super stream is the same one, so the partitions decide.
            var existing = await connection.GetPartitionsAsync(definition.Name, cancellationToken)
                .ConfigureAwait(false);
            if (!existing.SequenceEqual(partitions, StringComparer.Ordinal))
            {
                throw new BrokerException(
                    $"The super stream '{definition.Name}' already exists with other partitions: {string.Join(", ", existing)}.",
                    exception)
                {
                    Code = exception.Code,
                    Condition = exception.Condition,
                };
            }
        }
    }

    public async Task DeleteSuperStreamAsync(
        string superStream,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(superStream);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        await connection.DeleteSuperStreamAsync(superStream, cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<string>> GetPartitionsAsync(
        string superStream,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(superStream);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        return await connection.GetPartitionsAsync(superStream, cancellationToken).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<string>> GetRouteAsync(
        string superStream,
        string routingKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(superStream);
        ArgumentNullException.ThrowIfNull(routingKey);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        return await connection.GetRouteAsync(routingKey, superStream, cancellationToken).ConfigureAwait(false);
    }

    public async Task<ulong?> QueryOffsetAsync(
        string consumerName,
        string stream,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        return await connection.QueryOffsetAsync(consumerName, stream, cancellationToken).ConfigureAwait(false);
    }

    public async Task StoreOffsetAsync(
        string consumerName,
        string stream,
        ulong offset,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        var connection = await _getConnection(cancellationToken).ConfigureAwait(false);
        connection.Frames.Write(new StoreOffsetFrame(consumerName, stream, offset));

        // The broker does not answer the store, but it handles requests in order, so the query shows the result.
        var stored = await connection.QueryOffsetAsync(consumerName, stream, cancellationToken).ConfigureAwait(false);
        if (stored != offset)
        {
            throw new BrokerException(
                $"The broker did not store the offset of '{consumerName}' for the stream '{stream}'.");
        }
    }
}
