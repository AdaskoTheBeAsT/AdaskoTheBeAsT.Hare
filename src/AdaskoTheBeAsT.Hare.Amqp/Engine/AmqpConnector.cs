using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>Opens connections. It tries every endpoint once, starting with a random one.</summary>
internal sealed class AmqpConnector
{
    private readonly ClientContext _context;
    private readonly ITransportFactory _transports;

    public AmqpConnector(ClientContext context)
    {
        _context = context;
        _transports = context.Options.TransportFactory
                      ?? new SocketTransportFactory(context.Options.CreateSocketOptions());
    }

    /// <summary>Opens a connection and declares the topology.</summary>
    public async Task<AmqpConnection> ConnectAsync(CancellationToken cancellationToken)
    {
        var connection = await OpenAnyAsync(cancellationToken).ConfigureAwait(false);
        if (_context.Options.Topology is not { } topology)
        {
            return connection;
        }

        try
        {
            // The function belongs to the application and may ignore the token, which must not block a close.
            await topology(connection.Management, cancellationToken)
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

    private async Task<AmqpConnection> OpenAnyAsync(CancellationToken cancellationToken)
    {
        var endpoints = _context.Options.Endpoints;
        var next = Random.Shared.Next(endpoints.Count);
        var remaining = endpoints.Count;
        while (true)
        {
            var endpoint = endpoints[next];
            next = (next + 1) % endpoints.Count;
            remaining--;
            try
            {
                return await OpenAsync(endpoint, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception) when (
                remaining > 0
                && exception is not AuthenticationFailedException
                && !cancellationToken.IsCancellationRequested)
            {
                AmqpLog.ConnectFailed(_context.Logger, endpoint, exception);
            }
        }
    }

    private async Task<AmqpConnection> OpenAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        using var timeout = new CancellationTokenSource(_context.Options.ConnectTimeout, _context.TimeProvider);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
        try
        {
            var credentials = await _context.Options.Credentials.WaitForCredentialsAsync(limit.Token)
                .ConfigureAwait(false);
            var transport = await _transports.ConnectAsync(endpoint, limit.Token).ConfigureAwait(false);
            return await AmqpConnection.OpenAsync(_context, transport, credentials, limit.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException exception) when (
            timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Connecting to {endpoint} took too long.", exception);
        }
    }
}
