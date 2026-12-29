using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <inheritdoc/>
internal sealed class StreamConnector : IStreamConnector
{
    private readonly StreamClientOptions _options;
    private readonly ITransportFactory _transports;
    private readonly StreamHandshake _handshake;
    private readonly HareMetrics _metrics;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;

    public StreamConnector(
        StreamClientOptions options,
        HareMetrics metrics,
        ILogger logger,
        TimeProvider timeProvider)
    {
        _options = options;
        _transports = options.TransportFactory ?? new SocketTransportFactory(options.CreateSocketOptions());
        _handshake = new StreamHandshake(options, logger, timeProvider);
        _metrics = metrics;
        _logger = logger;
        _timeProvider = timeProvider;
    }

    public async Task<StreamConnection> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        using var timeout = new CancellationTokenSource(_options.ConnectTimeout, _timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, cancellationToken);
        try
        {
            return await OpenAsync(endpoint, linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException exception) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Connecting to {endpoint} took longer than {_options.ConnectTimeout}."),
                exception);
        }
        catch (Exception exception) when (exception is SocketException or IOException or AuthenticationException)
        {
            throw new ConnectionClosedException($"Connecting to {endpoint} failed: {exception.Message}", exception);
        }
    }

    public async Task<StreamConnection> ConnectAnyAsync(CancellationToken cancellationToken)
    {
        var endpoints = _options.Endpoints;
        var start = Random.Shared.Next(endpoints.Count);
        var errors = new List<Exception>(endpoints.Count);
        for (var i = 0; i < endpoints.Count; i++)
        {
            var endpoint = endpoints[(start + i) % endpoints.Count];
            try
            {
                return await ConnectAsync(endpoint, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is TimeoutException or ConnectionClosedException
                                                  or BrokerException { IsTransient: true })
            {
                StreamLog.ConnectFailed(_logger, endpoint, exception);
                errors.Add(exception);
            }
        }

        throw errors.Count == 1
            ? errors[0]
            : new ConnectionClosedException(
                $"None of the brokers can be reached: {string.Join(", ", endpoints.Select(endpoint => endpoint.ToString()))}.",
                new AggregateException(errors));
    }

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP001:Dispose created",
        Justification = "The connection owns the transport.")]
    private async Task<StreamConnection> OpenAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        var transport = await _transports.ConnectAsync(endpoint, cancellationToken).ConfigureAwait(false);
        var connection = new StreamConnection(transport, _options, _metrics, _logger, _timeProvider);
        try
        {
            await _handshake.RunAsync(connection, cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }
}
