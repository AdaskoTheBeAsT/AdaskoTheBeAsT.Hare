using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Keeps one connection to any broker for requests that do not belong to a producer or a consumer.</summary>
internal sealed class StreamLocator
    : IStreamLocator,
        IAsyncDisposable
{
    private readonly IStreamConnector _connector;
    private readonly Func<IStreamTopology, CancellationToken, ValueTask>? _topology;
    private readonly IStreamAddressResolver? _addressResolver;
    private readonly ConnectionSupervisor<StreamConnection> _supervisor;

    public StreamLocator(
        IStreamConnector connector,
        StreamClientOptions options,
        ILogger logger,
        TimeProvider timeProvider)
    {
        _connector = connector;
        _topology = options.Topology;
        _addressResolver = options.AddressResolver;
        _supervisor = new ConnectionSupervisor<StreamConnection>(
            ConnectAsync,
            options.ReconnectPolicy,
            timeProvider,
            logger);
    }

    public ValueTask<StreamConnection> GetConnectionAsync(CancellationToken cancellationToken) =>
        _supervisor.GetAsync(cancellationToken);

    public async Task<HareEndpoint> FindLeaderAsync(
        string stream,
        CancellationToken cancellationToken)
    {
        var metadata = await GetMetadataAsync(stream, cancellationToken).ConfigureAwait(false);
        return Resolve(metadata.Leader ?? throw CreateUnavailable(stream));
    }

    public async Task<IReadOnlyList<HareEndpoint>> FindReadersAsync(
        string stream,
        CancellationToken cancellationToken)
    {
        var metadata = await GetMetadataAsync(stream, cancellationToken).ConfigureAwait(false);
        var replicas = metadata.Replicas.ToArray();
        Random.Shared.Shuffle(replicas);
        var nodes = metadata.Leader is { } leader ? replicas.Append(leader) : replicas;
        var addresses = nodes.Select(Resolve).Distinct().ToArray();
        return addresses.Length == 0 ? throw CreateUnavailable(stream) : addresses;
    }

    public ValueTask DisposeAsync() => _supervisor.DisposeAsync();

    private static HareException CreateUnavailable(string stream) =>
        StreamErrors.Create(StreamResponseCode.StreamNotAvailable, $"Finding a node for the stream '{stream}'");

    private HareEndpoint Resolve(HareEndpoint advertised) => _addressResolver?.Resolve(advertised) ?? advertised;

    private async Task<StreamMetadata> GetMetadataAsync(
        string stream,
        CancellationToken cancellationToken)
    {
        var connection = await _supervisor.GetAsync(cancellationToken).ConfigureAwait(false);
        var streams = await connection.GetMetadataAsync([stream], cancellationToken).ConfigureAwait(false);
        var metadata = streams.GetValueOrDefault(stream);
        var code = metadata?.Code ?? StreamResponseCode.StreamDoesNotExist;
        return metadata is not null && code == StreamResponseCode.Ok
            ? metadata
            : throw StreamErrors.Create(code, $"Finding the stream '{stream}'");
    }

    private async Task<StreamConnection> ConnectAsync(CancellationToken cancellationToken)
    {
        var connection = await _connector.ConnectAnyAsync(cancellationToken).ConfigureAwait(false);
        if (_topology is null)
        {
            return connection;
        }

        try
        {
            // The function belongs to the application and may ignore the token, which must not block a close.
            await _topology(new StreamTopology(_ => ValueTask.FromResult(connection)), cancellationToken)
                .AsTask()
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }
}
