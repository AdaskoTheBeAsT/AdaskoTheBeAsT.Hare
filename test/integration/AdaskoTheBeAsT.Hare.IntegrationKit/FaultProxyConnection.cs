using System;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Net.Sockets;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.IntegrationKit;

[SuppressMessage(
    "Design",
    "CA1001:Types that own disposable fields should be disposable",
    Justification = "RunAsync closes both sockets.")]
internal sealed class FaultProxyConnection
{
    private readonly FaultProxy _proxy;
    private readonly int _number;
    private readonly Socket _client;

    private readonly Socket _broker = new(SocketType.Stream, ProtocolType.Tcp)
    {
        NoDelay = true,
    };

    public FaultProxyConnection(
        FaultProxy proxy,
        int number,
        Socket client)
    {
        _proxy = proxy;
        _number = number;
        _client = client;
        _client.NoDelay = true;
    }

    public Task Completion { get; private set; } = Task.CompletedTask;

    public void Start(
        HareEndpoint broker,
        Action onClosed) =>
        Completion = Task.Run(() => RunAsync(broker, onClosed));

    /// <summary>Closes both sides with a TCP reset.</summary>
    public void Kill()
    {
        _client.Close(0);
        _broker.Close(0);
    }

    private async Task RunAsync(
        HareEndpoint broker,
        Action onClosed)
    {
        try
        {
            await _broker.ConnectAsync(broker.Host, broker.Port);
            await Task.WhenAny(
                PumpAsync(_client, _broker, () => TimeSpan.Zero),
                PumpAsync(_broker, _client, () => _proxy.ReplyDelay(_number)));
        }
        catch (Exception exception) when (exception is SocketException or ObjectDisposedException)
        {
            // The broker is gone. The client sees a closed connection.
            return;
        }
        finally
        {
            _client.Dispose();
            _broker.Dispose();
            onClosed();
        }
    }

    private async Task PumpAsync(
        Socket source,
        Socket target,
        Func<TimeSpan> getDelay)
    {
        var buffer = new byte[64 * 1024];
        try
        {
            int read;
            while ((read = await source.ReceiveAsync(buffer)) > 0)
            {
                var delay = getDelay();
                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay);
                }

                while (_proxy.IsFrozen
                       && source.Connected)
                {
                    await Task.Delay(10);
                }

                var sent = 0;
                while (sent < read)
                {
                    sent += await target.SendAsync(buffer.AsMemory(sent, read - sent));
                }
            }
        }
        catch (Exception exception) when (exception is SocketException or ObjectDisposedException or IOException)
        {
            // One side closed the connection, so the other side is closed too.
            return;
        }
    }
}
