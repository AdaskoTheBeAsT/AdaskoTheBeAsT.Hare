# Closing a super stream Producer or Consumer can leave a partition connection open after StreamSystem.Close()

> Draft for https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/issues/new. Not filed yet.

**Describe the bug**

When a partition of a super stream `Producer` or `Consumer` takes longer than 3 s to close, `Close()` returns while that partition's close is still running. If the application then calls `StreamSystem.Close()`, the pending close fails and never closes the partition's connection. The socket stays open, heartbeats keep the connection alive on the broker, and it goes away only when the process exits.

The path at v1.14.0:

1. `RawSuperStreamProducer.Close()` and `RawSuperStreamConsumer.Close()` call `Dispose()` ([producer](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/RawSuperStreamProducer.cs#L299-L345), [consumer](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/RawSuperStreamConsumer.cs#L192-L213)). `Dispose()` disposes each partition entity, and [`AbstractEntity.Dispose`](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/AbstractEntity.cs#L120-L126) waits at most `Consts.MidWait` (3 s) for the partition's `Close()`. On a timeout it logs `Failed to close … in time` and returns, and the close keeps running.
2. The pending close is waiting for the broker's reply to `DeletePublisher` or `Unsubscribe`, which can take up to `RpcTimeOut` (10 s by default).
3. [`StreamSystem.Close()`](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/StreamSystem.cs#L209-L231) then disposes both connection pools. [`ConnectionsPool.Dispose()`](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/ConnectionsPool.cs#L612-L617) disposes the pool's `SemaphoreSlim` and, [by design](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/ConnectionsPool.cs#L589-L598), leaves the pool's connections open.
4. When the reply arrives, [`AbstractEntity.Shutdown`](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/AbstractEntity.cs#L88-L106) calls [`Client.MaybeClose`](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/Client.cs#L927-L942), which calls [`ConnectionsPool.MaybeClose`](https://github.com/rabbitmq/rabbitmq-stream-dotnet-client/blob/v1.14.0/RabbitMQ.Stream.Client/ConnectionsPool.cs#L482-L498). Its `_semaphoreSlim.Wait()` throws `ObjectDisposedException`, so `Client.Close` is never called. Nothing observes the faulted task, so nothing is logged.

**Reproduction steps**

1. Run RabbitMQ 4.4.2 with the `rabbitmq_stream` plugin.
2. Run this program with `dotnet run -- <stream port> [user] [password] [delay seconds]`. To make each partition close take longer than 3 s without depending on broker load, the program puts a local proxy in front of the broker. Once closing starts, the proxy delays the broker's replies on the partition connections by 4 s. The locator connection is not delayed. The proxy also counts the connections the client still holds open.

`leakrepro.csproj`:

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net10.0</TargetFramework>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="RabbitMQ.Stream.Client" Version="1.14.0" />
  </ItemGroup>
</Project>
```

`Program.cs`:

```csharp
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
```

Output with client 1.14.0:

| Delay argument | Open connections before close | Open connections 15 s after `StreamSystem.Close()` |
|---|---|---|
| `0` (no delay) | 3 | 0 |
| `2` (below the 3 s wait) | 3 | 0 |
| `4` | 3 | 1 |

With a logger attached, a 4 s run logs one warning per partition. This output comes from a variant of the program that names the super stream `slow-super`:

```
warn: RabbitMQ.Stream.Client.Reliable.Producer[0] Failed to close Producer id 0 for stream: slow-super-0, identifier: reference: ,Client ProvidedName slow-super-producer, Token IsCancellationRequested: True  in time
warn: RabbitMQ.Stream.Client.Reliable.Producer[0] Failed to close Producer id 0 for stream: slow-super-1, identifier: reference: ,Client ProvidedName slow-super-producer, Token IsCancellationRequested: True  in time
```

`rabbitmq-streams list_stream_connections client_properties` lists the leftover partition connection until the program exits. Only one of the two connections is left because the first partition's reply arrives while `Dispose()` waits on the second partition, which is before the pool is disposed.

The same happens with a super stream `Consumer` (`IsSuperStream = true`, `IsSingleActiveConsumer = true`). With the same proxy and a 4 s delay on a two-partition super stream:

| Entity | `Close()` took | Connections left 15 s after `StreamSystem.Close()` |
|---|---|---|
| Super stream `Producer` | 6020 ms | 1 |
| Super stream `Consumer` | 6018 ms | 1 |
| One reliable `Producer` per partition stream | 4028 ms | 0 |
| Super stream `Producer`, then an 11 s wait before `StreamSystem.Close()` | 6032 ms | 0 |
| Super stream `Consumer`, then an 11 s wait before `StreamSystem.Close()` | 6032 ms | 0 |

**Expected behavior**

`Close()` on a super stream `Producer` or `Consumer` returns after each partition's connection is released, as `Close()` on a single-stream `Producer` does. At the least, `StreamSystem.Close()` should not leave a connection open while a partition close is still pending.

**Additional context**

RabbitMQ.Stream.Client 1.14.0, .NET 10 and .NET 11, on Windows 11 and on an Ubuntu CI runner, RabbitMQ 4.4.2. The same code is on `main`. We first saw this in CI: a super stream producer's partition close took more than 3 s (we have not found out why), and the connection stayed open after the application had closed its producers, consumers and `StreamSystem`.

Possible fixes:

- Make `RawSuperStreamProducer.Close()` and `RawSuperStreamConsumer.Close()` await each partition's `Close()` instead of calling `Dispose()`, so the 3 s limit applies only to `Dispose()`.
- Or let a pending close release its connection when the pool is already disposed, for example by closing the client directly. The comment in `ConnectionsPool.Close()` already mentions closing all connections when the `StreamSystem` closes, as the Java and Go clients do.

A smaller issue on the same lines: `Close()` in both classes calls `Task.FromResult(ResponseCode.Ok)` inside `if (_disposed)` without returning it, so a second `Close()` calls `Dispose()` again. That is harmless today because each partition then returns early.

Related but different:

- #514: a race in `Connection.Close()` that also leaves the socket open, from `StreamSystem.Close()` on a healthy connection.
- #310, fixed by #313 in 2023: a consumer close timeout that left the connection pending, on a code path that no longer exists.
