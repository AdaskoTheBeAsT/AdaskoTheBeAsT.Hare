using System;
using System.IO;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp091.Connections;

/// <summary>Opens a connection to the first endpoint that works.</summary>
internal sealed class Amqp091Connector
{
    private readonly Amqp091ClientOptions _options;
    private readonly ITransportFactory _transportFactory;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly HareMetrics _metrics;

    public Amqp091Connector(
        Amqp091ClientOptions options,
        TimeProvider timeProvider,
        ILogger logger,
        HareMetrics metrics)
    {
        _options = options;
        _transportFactory = options.TransportFactory ?? new SocketTransportFactory(options.CreateSocketOptions());
        _timeProvider = timeProvider;
        _logger = logger;
        _metrics = metrics;
    }

    public async Task<Amqp091Connection> ConnectAsync(CancellationToken cancellationToken)
    {
        var endpoints = _options.Endpoints;
        var first = Random.Shared.Next(endpoints.Count);
        for (var i = 0; i < endpoints.Count - 1; i++)
        {
            var endpoint = endpoints[(first + i) % endpoints.Count];
            try
            {
                return await ConnectAsync(endpoint, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is (HareException or TimeoutException)
                                                  and not AuthenticationFailedException)
            {
                Amqp091Log.EndpointFailed(_logger, endpoint, exception);
            }
        }

        var last = endpoints[(first + endpoints.Count - 1) % endpoints.Count];
        return await ConnectAsync(last, cancellationToken).ConfigureAwait(false);
    }

    private async Task<Amqp091Connection> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        using var timeout = new CancellationTokenSource(_options.ConnectTimeout, _timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
        try
        {
            var transport = await _transportFactory.ConnectAsync(endpoint, linked.Token).ConfigureAwait(false);
            return await OpenAsync(transport, linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException exception)
            when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Connecting to {endpoint} took longer than the connect timeout.", exception);
        }
        catch (Exception exception) when (exception is IOException or SocketException)
        {
            throw new ConnectionClosedException($"Connecting to {endpoint} failed: {exception.Message}", exception);
        }
        catch (AuthenticationException exception)
        {
            throw new AuthenticationFailedException($"The TLS handshake with {endpoint} failed.", exception);
        }
    }

    private async Task<Amqp091Connection> OpenAsync(
        ITransport transport,
        CancellationToken cancellationToken)
    {
        var frames = new FrameConnection(
            transport,
            new FrameConnectionOptions
            {
                OutputHighWaterMark = _options.OutputHighWaterMark,
            },
            _timeProvider);
        var context = new ConnectionContext(frames, _options, _timeProvider, _logger, _metrics);
        try
        {
            frames.Start(new ConnectionProtocol(context));
            HareCredentials credentials =
                await new ConnectionHandshake(context).RunAsync(cancellationToken).ConfigureAwait(false);
            return new Amqp091Connection(context, credentials);
        }
        catch
        {
            await context.Control.WaitForCloseOkAsync(_options.CloseTimeout).ConfigureAwait(false);
            await frames.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }
}
