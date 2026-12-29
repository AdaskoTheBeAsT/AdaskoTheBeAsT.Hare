using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.IntegrationKit;

/// <summary>
/// A TCP proxy in front of a broker. It counts open connections, delays what the broker sends, stops forwarding, and
/// kills connections.
/// </summary>
public sealed class FaultProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly HareEndpoint _broker;
    private readonly ConcurrentDictionary<int, FaultProxyConnection> _connections = new();
    private Task _acceptLoop = Task.CompletedTask;
    private int _accepted;
    private int _open;

    public FaultProxy(HareEndpoint broker)
    {
        _broker = broker;
    }

    /// <summary>Gets the address to give to the client.</summary>
    public HareEndpoint Endpoint => new("127.0.0.1", ((IPEndPoint)_listener.LocalEndpoint).Port);

    /// <summary>Gets the number of client connections that are still open.</summary>
    public int OpenConnections => Volatile.Read(ref _open);

    /// <summary>Gets the number of client connections since the start.</summary>
    public int AcceptedConnections => Volatile.Read(ref _accepted);

    /// <summary>
    /// Gets or sets the delay for data from the broker. It gets the number of the connection, starting at 1.
    /// </summary>
    public Func<int, TimeSpan> ReplyDelay { get; set; } = static _ => TimeSpan.Zero;

    /// <summary>Gets or sets a value indicating whether new connections are closed at once.</summary>
    public bool RefuseConnections { get; set; }

    /// <summary>Gets or sets a value indicating whether nothing is forwarded, while all connections stay open.</summary>
    public bool IsFrozen { get; set; }

    public static FaultProxy Start(HareEndpoint broker)
    {
        var proxy = new FaultProxy(broker);
        proxy._listener.Start();
        proxy._acceptLoop = Task.Run(proxy.AcceptLoopAsync);
        return proxy;
    }

    /// <summary>Resets every open connection.</summary>
    /// <returns>How many connections were open.</returns>
    public int KillConnections()
    {
        var connections = _connections.Values.ToArray();
        foreach (var connection in connections)
        {
            connection.Kill();
        }

        return connections.Length;
    }

    public async ValueTask DisposeAsync()
    {
        _listener.Stop();
        await _acceptLoop;
        KillConnections();
        await Task.WhenAll(_connections.Values.Select(connection => connection.Completion));
        _listener.Dispose();
    }

    private async Task AcceptLoopAsync()
    {
        while (true)
        {
            Socket client;
            try
            {
                client = await _listener.AcceptSocketAsync();
            }
            catch (Exception exception) when (exception is SocketException or ObjectDisposedException)
            {
                return;
            }

            var number = Interlocked.Increment(ref _accepted);
            if (RefuseConnections)
            {
                client.Dispose();
                continue;
            }

            Interlocked.Increment(ref _open);
            var connection = new FaultProxyConnection(this, number, client);
            _connections[number] = connection;
            connection.Start(
                _broker,
                () =>
                {
                    _connections.TryRemove(number, out _);
                    Interlocked.Decrement(ref _open);
                });
        }
    }
}
