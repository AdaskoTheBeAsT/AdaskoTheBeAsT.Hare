using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

public sealed class ResilienceTest : IAsyncDisposable
{
    private readonly BrokerFixture _fixture;
    private readonly FaultProxy _proxy;
    private readonly StreamClient _client;
    private readonly string _stream = TestClients.NewName();
    private readonly MessageCollector _collector = new();

    public ResilienceTest(BrokerFixture fixture)
    {
        _fixture = fixture;
        _proxy = FaultProxy.Start(fixture.Broker.StreamEndpoint);
        _client = TestClients.Create(_proxy.Endpoint);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _proxy.DisposeAsync();
    }

    [Theory(Timeout = 120_000)]
    [InlineData(null)]
    [InlineData("importer")]
    public async Task ConfirmedMessagesSurviveRepeatedConnectionLossAsync(string? producerName)
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(
            new StreamProducerOptions(_stream)
            {
                Name = producerName,
            });
        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
                Name = "reader",
                Tracking = StreamOffsetTracking.Automatic,
                AutoStoreMessageCount = 50,
            },
            _collector.HandleAsync);
        var confirmed = new ConcurrentQueue<string>();
        var unknown = new ConcurrentQueue<string>();
        using var stop = new CancellationTokenSource();
        var publishers = Enumerable.Range(0, 8).Select(id => Task.Run(() => PublishAsync(id))).ToArray();

        for (var i = 0; i < 8; i++)
        {
            await Task.Delay(400);
            _proxy.KillConnections();
        }

        await Task.Delay(400);
        await stop.CancelAsync();
        await Task.WhenAll(publishers);

        await Eventually.TrueAsync(
            () => confirmed.ToHashSet(StringComparer.Ordinal).IsSubsetOf(_collector.Texts),
            "every confirmed message arrived",
            TimeSpan.FromSeconds(30));
        confirmed.Should().NotBeEmpty();
        _collector.Messages.Select(message => message.Offset).Should().BeInAscendingOrder().And.OnlyHaveUniqueItems();
        if (producerName is not null)
        {
            unknown.Should().BeEmpty();
            _collector.Texts.Should().OnlyHaveUniqueItems();
        }

        async Task PublishAsync(int id)
        {
            var next = 0;
            while (!stop.IsCancellationRequested)
            {
                var text = string.Create(CultureInfo.InvariantCulture, $"{id}-{next++}");
                try
                {
                    await producer.PublishAsync(TestMessages.Body(text));
                    confirmed.Enqueue(text);
                }
                catch (PublishOutcomeUnknownException)
                {
                    unknown.Enqueue(text);
                }
            }
        }
    }

    [Fact(Timeout = 60_000)]
    public async Task AnIdleConsumerAtTheEndGetsWhatWasPublishedDuringAReconnectAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var direct = TestClients.Create(_fixture.Broker.StreamEndpoint);
        await using var producer = await direct.CreateProducerAsync(new StreamProducerOptions(_stream));
        await producer.PublishAsync(TestMessages.Body("old"));
        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream),
            _collector.HandleAsync);

        _proxy.RefuseConnections = true;
        _proxy.KillConnections();
        await producer.PublishAsync(TestMessages.Body("during"));
        await Task.Delay(300);
        _proxy.RefuseConnections = false;

        await _collector.WaitForAsync(1);
        await producer.PublishAsync(TestMessages.Body("after"));
        await _collector.WaitForAsync(2);
        _collector.Texts.Should().Equal("during", "after");
    }

    [Fact(Timeout = 60_000)]
    public async Task ARunningHandlerIsNotRepeatedAfterAReconnectAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(new StreamProducerOptions(_stream));
        await producer.PublishBatchAsync(TestMessages.Bodies(10));
        var entered = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
            },
            async (
                delivery,
                _) =>
            {
                _collector.Add(delivery);
                if (_collector.Count == 5)
                {
                    entered.SetResult();
                    await release.Task;
                }
            });
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var accepted = _proxy.AcceptedConnections;

        _proxy.KillConnections();
        await Eventually.TrueAsync(() => _proxy.AcceptedConnections > accepted, "the client connected again");
        await producer.PublishAsync(TestMessages.Body("m10"));
        release.SetResult();

        await _collector.WaitForAsync(11);
        _collector.Texts.Should().Equal(TestMessages.Texts(11));
    }

    [Fact(Timeout = 60_000)]
    public async Task AWrongPasswordFailsFastAsync()
    {
        await using var client = new StreamClient(
            TestClients.CreateOptions(_proxy.Endpoint) with
            {
                Credentials = new StaticCredentialsProvider(BrokerContainer.UserName, "wrong"),
            });
        var started = Stopwatch.GetTimestamp();

        var connect = () => client.ConnectAsync(TestContext.Current.CancellationToken);

        await connect.Should().ThrowAsync<AuthenticationFailedException>();
        Stopwatch.GetElapsedTime(started).Should().BeLessThan(TimeSpan.FromSeconds(10));
        _proxy.AcceptedConnections.Should().Be(1);
    }

    [Fact(Timeout = 60_000)]
    public async Task CredentialsAreRefreshedOnTheOpenConnectionAsync()
    {
        var provider = new ExpiringCredentialsProvider(TimeSpan.FromSeconds(2));
        await using var client = new StreamClient(
            TestClients.CreateOptions(_proxy.Endpoint) with
            {
                Credentials = provider,
            });
        await client.ConnectAsync(TestContext.Current.CancellationToken);

        await Eventually.TrueAsync(() => provider.RequestCount >= 3, "the credentials were refreshed twice");

        (await client.Topology.StreamExistsAsync(_stream)).Should().BeFalse();
        _proxy.AcceptedConnections.Should().Be(1);
    }

    [Fact(Timeout = 60_000)]
    public async Task ASilentBrokerIsDetectedByHeartbeatsAsync()
    {
        await using var client = new StreamClient(
            TestClients.CreateOptions(_proxy.Endpoint) with
            {
                Heartbeat = TimeSpan.FromSeconds(1),
                Topology = async (
                        topology,
                        cancellationToken) =>
                    await topology.CreateStreamAsync(new StreamDefinition(_stream), cancellationToken),
            });
        await using var producer = await client.CreateProducerAsync(
            new StreamProducerOptions(_stream),
            TestContext.Current.CancellationToken);
        await Task.Delay(3000);
        var accepted = _proxy.AcceptedConnections;
        accepted.Should().Be(2);

        // The frozen proxy cannot see that the client closed a socket, so the client side shows what was detected.
        _proxy.IsFrozen = true;
        var started = Stopwatch.GetTimestamp();
        var publish = async () => await producer.PublishAsync(TestMessages.Body("lost"));
        (await publish.Should().ThrowAsync<PublishOutcomeUnknownException>())
            .Which.InnerException.Should()
            .BeOfType<HeartbeatTimeoutException>();
        await Eventually.TrueAsync(() => _proxy.AcceptedConnections > accepted, "the client connected again");
        Stopwatch.GetElapsedTime(started).Should().BeLessThan(TimeSpan.FromSeconds(5));
        _proxy.IsFrozen = false;

        await producer.PublishAsync(TestMessages.Body("one"));
        await Eventually.TrueAsync(() => _proxy.OpenConnections == 2, "only the new connections are open");
    }

    [Fact(Timeout = 60_000)]
    public async Task ClosingWhileTheBrokerIsAwayIsQuickAsync()
    {
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(new StreamProducerOptions(_stream));
        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream),
            _collector.HandleAsync);
        _proxy.RefuseConnections = true;
        _proxy.KillConnections();
        await Task.Delay(200);
        var started = Stopwatch.GetTimestamp();

        await _client.DisposeAsync();

        Stopwatch.GetElapsedTime(started).Should().BeLessThan(TimeSpan.FromSeconds(5));
        _proxy.OpenConnections.Should().Be(0);
    }
}
