using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>
/// Sends every request on the current connection. All management requests can be repeated without harm, so a request
/// whose connection was lost is sent again.
/// </summary>
internal sealed class ResilientManagementChannel : IManagementChannel
{
    private const int MaximumAttempts = 3;

    private readonly IConnectionSource _connections;

    public ResilientManagementChannel(IConnectionSource connections)
    {
        _connections = connections;
    }

    public async Task<ManagementResponse> RequestAsync(
        string method,
        string path,
        AmqpValue body,
        CancellationToken cancellationToken)
    {
        var attempt = 0;
        while (true)
        {
            attempt++;
            var connection = await _connections.GetConnectionAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                return await connection.ManagementChannel.RequestAsync(method, path, body, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ConnectionClosedException) when (attempt < MaximumAttempts)
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
        }
    }
}
