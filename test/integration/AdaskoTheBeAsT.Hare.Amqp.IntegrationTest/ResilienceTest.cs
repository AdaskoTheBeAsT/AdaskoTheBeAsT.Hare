using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

public sealed class ResilienceTest
{
    private const int TestTimeout = 120_000;

    private readonly BrokerFixture _fixture;

    public ResilienceTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task WrongPasswordFailsFastAsync()
    {
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        await using var client = TestClients.Create(proxy.Endpoint, password: "wrong");
        var started = Stopwatch.GetTimestamp();

        var connect = () => client.ConnectAsync(TestContext.Current.CancellationToken);

        await connect.Should().ThrowAsync<AuthenticationFailedException>();
        Stopwatch.GetElapsedTime(started).Should().BeLessThan(TimeSpan.FromSeconds(10));
        proxy.AcceptedConnections.Should().Be(1);
        await Eventually.TrueAsync(() => proxy.OpenConnections == 0, "the connection is closed");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ClosingWithASlowBrokerLeavesNoConnectionAsync()
    {
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        for (var round = 0; round < 5; round++)
        {
            proxy.ReplyDelay = static _ => TimeSpan.Zero;
            var client = TestClients.Create(proxy.Endpoint, closeTimeout: TimeSpan.FromSeconds(1));
            await client.ConnectAsync(TestContext.Current.CancellationToken);
            var queue = TestClients.CreateName("slow");
            await client.Management.DeclareQueueAsync(
                new AmqpQueueDefinition
                {
                    Name = queue,
                    IsExclusive = true,
                });
            await using var publisher = await client.CreatePublisherAsync(
                new AmqpPublisherOptions
                {
                    Address = AmqpAddress.Queue(queue),
                });
            await using var consumer = await client.ConsumeAsync(
                new AmqpConsumerOptions(queue),
                new MessageCollector().HandleAsync);
            await publisher.PublishAsync("one"u8.ToArray());
            var delay = TimeSpan.FromMilliseconds(500 * round);
            proxy.ReplyDelay = _ => delay;

            await client.DisposeAsync();

            await WaitForTheEndAsync(proxy);
            proxy.OpenConnections.Should().Be(0);
        }
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ClosingWhileConnectingLeavesNoConnectionAsync()
    {
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        proxy.ReplyDelay = static _ => TimeSpan.FromMilliseconds(300);
        for (var delay = 0; delay < 1500; delay += 250)
        {
            var client = TestClients.Create(proxy.Endpoint);
            var connecting = client.ConnectAsync();
            await Task.Delay(delay, TestContext.Current.CancellationToken);

            await client.DisposeAsync();

            await connecting.ContinueWith(_ => { }, TaskScheduler.Default);
            await WaitForTheEndAsync(proxy);
            proxy.OpenConnections.Should().Be(0);
        }
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LostConnectionsLoseNoConfirmedMessageAsync(bool republish)
    {
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        var queue = TestClients.CreateName("lost");
        await using var client = TestClients.Create(
            proxy.Endpoint,
            topology: async (
                management,
                cancellationToken) => await management.DeclareQueueAsync(
                new AmqpQueueDefinition
                {
                    Name = queue,
                    Type = AmqpQueueType.Quorum,
                },
                cancellationToken));
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(new AmqpConsumerOptions(queue), collector.HandleAsync);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
                RepublishUnconfirmed = republish,
            });
        var confirmed = new ConcurrentQueue<string>();
        var unknown = 0;
        using var stop = new CancellationTokenSource();
        var publishers = Enumerable.Range(0, 8)
            .Select(worker => Task.Run(async () =>
            {
                var i = 0;
                while (!stop.IsCancellationRequested)
                {
                    i++;
                    var text = string.Create(CultureInfo.InvariantCulture, $"{worker}-{i}");
                    try
                    {
                        await publisher.PublishAsync(Encoding.UTF8.GetBytes(text));
                        confirmed.Enqueue(text);
                    }
                    catch (PublishOutcomeUnknownException)
                    {
                        Interlocked.Increment(ref unknown);
                    }
                }
            }))
            .ToArray();

        for (var i = 0; i < 6; i++)
        {
            var before = confirmed.Count;
            await Eventually.TrueAsync(
                () => confirmed.Count > before + 100,
                "messages are confirmed again",
                TimeSpan.FromSeconds(30));
            proxy.KillConnections().Should().BePositive();
        }

        await stop.CancelAsync();
        await Task.WhenAll(publishers).WaitAsync(TimeSpan.FromSeconds(30));
        await collector.WaitForAllAsync(confirmed);
        confirmed.Count.Should().BeGreaterThan(600);
        if (republish)
        {
            unknown.Should().Be(0);
        }

        proxy.AcceptedConnections.Should().BeGreaterThanOrEqualTo(6);
        await client.Management.DeleteQueueAsync(queue);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ManagementWaitsForTheNextConnectionAsync()
    {
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        await using var client = TestClients.Create(proxy.Endpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        proxy.RefuseConnections = true;
        proxy.KillConnections();

        var pending = client.Management.GetQueueAsync("no-such-queue");
        await Task.Delay(300);
        pending.IsCompleted.Should().BeFalse();
        proxy.RefuseConnections = false;

        (await pending.WaitAsync(TimeSpan.FromSeconds(20))).Should().BeNull();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConnectionClosedByTheOperatorComesBackAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = TestClients.CreateName("operator");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = queue,
            });
        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(new AmqpConsumerOptions(queue), collector.HandleAsync);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });
        var connection = await client.GetConnectionAsync();

        await _fixture.Broker.RunCtlAsync("close_all_connections", "maintenance");

        await connection.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        connection.CloseReason.Should().BeAssignableTo<HareException>().Which.Message.Should().NotBeEmpty();
        await publisher.PublishAsync("after"u8.ToArray());
        await collector.WaitForAsync(1);
        await client.Management.DeleteQueueAsync(queue);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConnectionSurvivesARefreshThatTheBrokerRefusesAsync()
    {
        // The broker of the tests has no OAuth plugin, so it cannot use a new token.
        var credentials = new ExpiringCredentialsProvider(TimeSpan.FromSeconds(3));
        await using var client = new AmqpClient(
            new AmqpClientOptions
            {
                Endpoints = [_fixture.Broker.AmqpEndpoint],
                Credentials = credentials,
            });
        var connection = await client.GetConnectionAsync(TestContext.Current.CancellationToken);

        await Eventually.TrueAsync(() => credentials.RequestCount >= 3, "the credentials were refreshed twice");

        connection.IsOpen.Should().BeTrue();
        (await connection.Management.GetQueueAsync("no-such-queue")).Should().BeNull();
    }

    /// <summary>The proxy notices the closed socket a moment later than the client.</summary>
    private static Task WaitForTheEndAsync(FaultProxy proxy) =>
        Eventually.TrueAsync(() => proxy.OpenConnections == 0, "the proxy saw the end", TimeSpan.FromSeconds(1));
}
