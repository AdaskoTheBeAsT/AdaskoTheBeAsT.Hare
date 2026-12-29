using System.Net;
using System.Net.Sockets;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

// Args: [stream port] [user] [password] [delay seconds, default 4]. A local proxy delays the broker's replies on the
// partition connections by 4 s, so each partition close takes longer than the client's 3 s wait.
var brokerPort = args.Length > 0 ? int.Parse(args[0]) : 5552;
var user = args.Length > 1 ? args[1] : "guest";
var password = args.Length > 2 ? args[2] : "guest";
var delaySeconds = args.Length > 3 ? int.Parse(args[3]) : 4;

var proxy = new DelayingProxy(new IPEndPoint(IPAddress.Loopback, brokerPort), TimeSpan.FromSeconds(delaySeconds));
var endpoint = proxy.Start();

var system = await StreamSystem.Create(new StreamSystemConfig
{
    UserName = user,
    Password = password,
    Endpoints = [endpoint],
    AddressResolver = new AddressResolver(endpoint),
});

const string superStream = "close-leak-repro";
if (!await system.SuperStreamExists(superStream))
{
    await system.CreateSuperStream(new PartitionsSuperStreamSpec(superStream, 2));
}

var producer = await Producer.Create(new ProducerConfig(system, superStream)
{
    SuperStreamConfig = new SuperStreamConfig { Routing = _ => "key" },
});

Console.WriteLine($"Open connections before close: {proxy.OpenConnections}");
proxy.DelayPartitionReplies = delaySeconds > 0;

await producer.Close();
await system.Close();

await Task.Delay(TimeSpan.FromSeconds(15));
Console.WriteLine($"Open connections 15 s after StreamSystem.Close(): {proxy.OpenConnections}");

sealed class DelayingProxy(IPEndPoint broker, TimeSpan delay)
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private int _accepted;
    private int _open;

    public volatile bool DelayPartitionReplies;

    public int OpenConnections => Volatile.Read(ref _open);

    public IPEndPoint Start()
    {
        _listener.Start();
        _ = AcceptAsync();
        return (IPEndPoint)_listener.LocalEndpoint;
    }

    private async Task AcceptAsync()
    {
        while (true)
        {
            var client = await _listener.AcceptTcpClientAsync();
            var isLocator = Interlocked.Increment(ref _accepted) == 1;
            _ = RelayAsync(client, isLocator);
        }
    }

    private async Task RelayAsync(TcpClient client, bool isLocator)
    {
        Interlocked.Increment(ref _open);
        try
        {
            using var downstream = client;
            using var upstream = new TcpClient();
            await upstream.ConnectAsync(broker);
            await Task.WhenAny(
                PumpAsync(downstream.GetStream(), upstream.GetStream(), () => false),
                PumpAsync(upstream.GetStream(), downstream.GetStream(), () => !isLocator && DelayPartitionReplies));
        }
        finally
        {
            Interlocked.Decrement(ref _open);
        }
    }

    private async Task PumpAsync(NetworkStream from, NetworkStream to, Func<bool> shouldDelay)
    {
        var buffer = new byte[64 * 1024];
        try
        {
            int read;
            while ((read = await from.ReadAsync(buffer)) > 0)
            {
                if (shouldDelay())
                {
                    await Task.Delay(delay);
                }

                await to.WriteAsync(buffer.AsMemory(0, read));
            }
        }
        catch (IOException)
        {
        }
    }
}
