using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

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
        var testToken = TestContext.Current.CancellationToken;
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        await using var client = TestClients.Create(proxy.Endpoint, password: "wrong");
        var started = Stopwatch.GetTimestamp();

        var connect = () => client.ConnectAsync(testToken);

        await connect.Should().ThrowAsync<AuthenticationFailedException>();
        Stopwatch.GetElapsedTime(started).Should().BeLessThan(TimeSpan.FromSeconds(10));
        proxy.AcceptedConnections.Should().Be(1);
        await WaitForTheEndAsync(proxy);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ClosingWithASlowBrokerLeavesNoConnectionAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        for (var round = 0; round < 5; round++)
        {
            proxy.ReplyDelay = static _ => TimeSpan.Zero;
            var queue = TestClients.CreateName("slow");
            var client = new Amqp091Client(
                TestClients.CreateOptions(
                        proxy.Endpoint,
                        topology: async (
                                topology,
                                token) =>
                            await topology.QueueDeclareAsync(queue, exclusive: true, cancellationToken: token))
                    with
                    {
                        CloseTimeout = TimeSpan.FromSeconds(1),
                    });
            await using var publisher = client.CreatePublisher();
            await using var consumer = await client.ConsumeAsync(
                new Amqp091ConsumerOptions
                {
                    Queue = queue,
                },
                new MessageCollector().HandleAsync,
                testToken);
            await publisher.PublishAsync(string.Empty, queue, TestClients.Encode("one"), cancellationToken: testToken);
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
        var testToken = TestContext.Current.CancellationToken;
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        proxy.ReplyDelay = static _ => TimeSpan.FromMilliseconds(300);
        for (var delay = 0; delay < 1750; delay += 250)
        {
            var client = TestClients.Create(proxy.Endpoint);
            var connecting = client.ConnectAsync(testToken);
            await Task.Delay(delay, testToken);

            await client.DisposeAsync();

            await connecting.ContinueWith(static _ => { }, TaskScheduler.Default);
            await WaitForTheEndAsync(proxy);
            proxy.OpenConnections.Should().Be(0);
        }
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LostConnectionsLoseNoConfirmedMessageAsync(bool republish)
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        var queue = TestClients.CreateName("lost");
        await using var client = TestClients.Create(
            proxy.Endpoint,
            topology: (
                topology,
                token) => DeclareQuorumQueueAsync(topology, queue, token));
        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            collector.HandleAsync,
            testToken);
        await using var publisher = client.CreatePublisher(
            new Amqp091PublisherOptions
            {
                RepublishUnconfirmed = republish,
            });
        var confirmed = new ConcurrentQueue<string>();
        var unknown = 0;
        using var stop = new CancellationTokenSource();
        var publishers = Enumerable.Range(0, 8)
            .Select(worker => PublishUntilStoppedAsync(
                publisher,
                queue,
                worker,
                confirmed,
                () => Interlocked.Increment(ref unknown),
                stop.Token))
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
        await Task.WhenAll(publishers).WaitAsync(TimeSpan.FromSeconds(30), testToken);
        await collector.WaitForAllAsync(confirmed);
        confirmed.Count.Should().BeGreaterThan(600);
        if (republish)
        {
            unknown.Should().Be(0);
        }

        proxy.AcceptedConnections.Should().BeGreaterThanOrEqualTo(6);
        await DeleteQueueAsync(client, queue);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ReconnectCreatesTheTopologyAgainAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        var queue = TestClients.CreateName("exclusive");
        var runs = 0;
        await using var client = TestClients.Create(
            proxy.Endpoint,
            topology: async (
                topology,
                token) =>
            {
                await topology.QueueDeclareAsync(queue, exclusive: true, cancellationToken: token);
                Interlocked.Increment(ref runs);
            });
        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            collector.HandleAsync,
            testToken);
        await using var publisher = client.CreatePublisher();
        for (var i = 1; i <= 4; i++)
        {
            await PublishUntilConfirmedAsync(publisher, queue, i.ToString(CultureInfo.InvariantCulture));
            await collector.WaitForAsync(i);
            proxy.KillConnections().Should().Be(1);
        }

        await Eventually.TrueAsync(() => Volatile.Read(ref runs) == 5, "the topology ran for every connection");
        consumer.CloseReason.Should().BeNull();
        collector.Texts.Should().Equal("1", "2", "3", "4");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConsumerComesBackAfterItsQueueWasDeletedAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = TestClients.CreateName("deleted");
        await channel.QueueDeclareAsync(queue, exclusive: true, cancellationToken: testToken);
        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            collector.HandleAsync,
            testToken);
        var single = await channel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            collector.HandleAsync,
            testToken);

        await channel.QueueDeleteAsync(queue, cancellationToken: testToken);
        await single.Completion.WaitAsync(TimeSpan.FromSeconds(10), testToken);
        await Task.Delay(500, testToken);
        await channel.QueueDeclareAsync(queue, exclusive: true, cancellationToken: testToken);
        await channel.PublishAsync(string.Empty, queue, TestClients.Encode("after"), cancellationToken: testToken);

        await collector.WaitForAsync(1);
        single.CloseReason.Should().NotBeNull();
        channel.IsOpen.Should().BeTrue();
        consumer.Completion.IsCompleted.Should().BeFalse();
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConnectionClosedByTheOperatorComesBackAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        var queue = TestClients.CreateName("operator");
        await using var client = TestClients.Create(
            _fixture.Broker.AmqpEndpoint,
            topology: (
                topology,
                token) => DeclareQuorumQueueAsync(topology, queue, token));
        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            collector.HandleAsync,
            testToken);
        await using var publisher = client.CreatePublisher();
        var connection = await client.GetConnectionAsync(testToken);

        await _fixture.Broker.RunCtlAsync("close_all_connections", "maintenance");

        await connection.Completion.WaitAsync(TimeSpan.FromSeconds(10), testToken);
        connection.CloseReason.Should().BeOfType<Amqp091BrokerException>().Which.Code.Should().Be(320);
        connection.CloseReason.Message.Should().Contain("maintenance");
        await PublishUntilConfirmedAsync(publisher, queue, "after");
        await collector.WaitForAsync(1);
        await DeleteQueueAsync(client, queue);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task LateReplyDoesNotAnswerTheNextRequestAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        await using var client = new Amqp091Client(
            TestClients.CreateOptions(proxy.Endpoint) with
            {
                RequestTimeout = TimeSpan.FromSeconds(1),
            });
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        await using var other = await connection.OpenChannelAsync(cancellationToken: testToken);
        var first = TestClients.CreateName("first");
        var second = TestClients.CreateName("second");
        proxy.ReplyDelay = static _ => TimeSpan.FromMilliseconds(1500);

        var declare = () => channel.QueueDeclareAsync(first, exclusive: true, cancellationToken: testToken);
        var publish = async () =>
        {
            using var limit = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
            await other.PublishAsync(string.Empty, first, TestClients.Encode("late"), cancellationToken: limit.Token);
        };

        await declare.Should().ThrowAsync<TimeoutException>();
        await publish.Should().ThrowAsync<OperationCanceledException>();
        proxy.ReplyDelay = static _ => TimeSpan.Zero;
        await Task.Delay(1000, testToken);
        var info = await channel.QueueDeclareAsync(second, exclusive: true, cancellationToken: testToken);
        info.Should().Be(new Amqp091QueueInfo(second, 0, 0));
        await other.PublishAsync(string.Empty, first, TestClients.Encode("next"), cancellationToken: testToken);
        (await channel.QueueDeclarePassiveAsync(first, testToken)).MessageCount.Should().Be(2);
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SilentBrokerIsNoticedByHeartbeatsAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        var queue = TestClients.CreateName("silent");
        await using var client = new Amqp091Client(
            TestClients.CreateOptions(
                    proxy.Endpoint,
                    topology: (
                        topology,
                        token) => DeclareQuorumQueueAsync(topology, queue, token))
                with
                {
                    Heartbeat = TimeSpan.FromSeconds(2),
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                });
        var connection = await client.GetConnectionAsync(testToken);

        // An idle connection must outlive several heartbeat intervals.
        await Task.Delay(TimeSpan.FromSeconds(7), testToken);
        connection.IsOpen.Should().BeTrue();
        proxy.IsFrozen = true;
        var started = Stopwatch.GetTimestamp();
        await connection.Completion.WaitAsync(TimeSpan.FromSeconds(20), testToken);

        connection.CloseReason.Should().BeOfType<HeartbeatTimeoutException>();
        Stopwatch.GetElapsedTime(started).Should().BeLessThan(TimeSpan.FromSeconds(8));
        proxy.IsFrozen = false;
        await using var publisher = client.CreatePublisher();
        await PublishUntilConfirmedAsync(publisher, queue, "after");
        await DeleteQueueAsync(client, queue);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ExpiringCredentialsAreSentToTheBrokerAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        var credentials = new ExpiringCredentialsProvider(TimeSpan.FromSeconds(3));
        await using var client = new Amqp091Client(
            TestClients.CreateOptions(_fixture.Broker.AmqpEndpoint) with
            {
                Credentials = credentials,
            });
        var connection = await client.GetConnectionAsync(testToken);

        await Eventually.TrueAsync(() => credentials.RequestCount >= 3, "the credentials were refreshed twice");

        await connection.UpdateSecretAsync(BrokerContainer.Password, testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        await channel.QueueDeclareAsync(string.Empty, exclusive: true, cancellationToken: testToken);
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BlockedConnectionHoldsMessagesBackUntilTheAlarmEndsAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await using var reader = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        var queue = TestClients.CreateName("blocked");
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        await channel.QueueDeclareAsync(queue, cancellationToken: testToken);
        await channel.PublishAsync(string.Empty, queue, TestClients.Encode("before"), cancellationToken: testToken);
        var duringBody = TestClients.Encode("during");
        var held = TestClients.Encode("held");
        Task blocked;
        var collector = new MessageCollector();
        await using var consumer = await reader.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            collector.HandleAsync,
            testToken);
        await collector.WaitForAsync(1);
        try
        {
            await _fixture.Broker.RunCtlAsync("set_vm_memory_high_watermark", "0");
            blocked = channel.PublishAsync(string.Empty, queue, duringBody, cancellationToken: testToken).AsTask();
            await Eventually.TrueAsync(() => connection.IsBlocked, "the broker blocked the connection");
            connection.BlockedReason.Should().NotBeNullOrEmpty();
            using var limit = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));
            var publish = async () =>
                await channel.PublishAsync(string.Empty, queue, held, cancellationToken: limit.Token);
            await publish.Should().ThrowAsync<OperationCanceledException>();
            blocked.IsCompleted.Should().BeFalse();
        }
        finally
        {
            await _fixture.Broker.RunCtlAsync("set_vm_memory_high_watermark", "0.6");
        }

        await blocked.WaitAsync(TimeSpan.FromSeconds(20), testToken);
        connection.IsBlocked.Should().BeFalse();
        connection.BlockedReason.Should().BeNull();
        await channel.PublishAsync(string.Empty, queue, TestClients.Encode("after"), cancellationToken: testToken);
        await collector.WaitForAsync(3);
        collector.Texts.Should().Equal("before", "during", "after");
        await channel.QueueDeleteAsync(queue, cancellationToken: testToken);
    }

    private static async Task PublishUntilStoppedAsync(
        Amqp091Publisher publisher,
        string queue,
        int worker,
        ConcurrentQueue<string> confirmed,
        Action onUnknown,
        CancellationToken stopToken)
    {
        var i = 0;
        while (!stopToken.IsCancellationRequested)
        {
            i++;
            var text = string.Create(CultureInfo.InvariantCulture, $"{worker}-{i}");
            try
            {
                await publisher.PublishAsync(
                    string.Empty,
                    queue,
                    TestClients.Encode(text),
                    mandatory: true,
                    cancellationToken: CancellationToken.None);
                confirmed.Enqueue(text);
            }
            catch (PublishOutcomeUnknownException)
            {
                onUnknown();
            }
        }
    }

    private static async Task PublishUntilConfirmedAsync(
        Amqp091Publisher publisher,
        string queue,
        string text)
    {
        while (true)
        {
            try
            {
                await publisher.PublishAsync(
                    string.Empty,
                    queue,
                    TestClients.Encode(text),
                    mandatory: true,
                    cancellationToken: TestContext.Current.CancellationToken);
                return;
            }
            catch (PublishOutcomeUnknownException)
            {
                // The publisher used a connection that was about to end, so the message is sent again.
                await Task.Delay(20, TestContext.Current.CancellationToken);
            }
        }
    }

    private static async ValueTask DeclareQuorumQueueAsync(
        IAmqp091Topology topology,
        string queue,
        CancellationToken cancellationToken) =>
        await topology.QueueDeclareAsync(
            queue,
            arguments: new AmqpMap
            {
                ["x-queue-type"] = "quorum",
            },
            cancellationToken: cancellationToken);

    private static Task DeleteQueueAsync(
        Amqp091Client client,
        string queue) =>
        client.ConfigureTopologyAsync(
            async (
                topology,
                token) => await topology.QueueDeleteAsync(queue, cancellationToken: token),
            TestContext.Current.CancellationToken);

    /// <summary>The proxy notices the closed socket a moment later than the client.</summary>
    private static Task WaitForTheEndAsync(FaultProxy proxy) =>
        Eventually.TrueAsync(() => proxy.OpenConnections == 0, "the proxy saw the end", TimeSpan.FromSeconds(1));
}
