using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Publishing;

public sealed class SuperStreamProducerTest
{
    private static readonly string[] Partitions = ["s-0", "s-1", "s-2"];

    [Fact(Timeout = Limits.Test)]
    public async Task TheSameKeyAlwaysGoesToTheSamePartitionAsync()
    {
        var broker = CreateBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateSuperStreamProducerAsync(
            new SuperStreamProducerOptions("s")
            {
                Name = "n",
            });

        for (var i = 0; i < 3; i++)
        {
            await Task.WhenAll(
                Enumerable.Range(0, 100)
                    .Select(key =>
                        producer.PublishAsync(
                                new string('k', key),
                                new[]
                                {
                                    (byte)key,
                                })
                            .AsTask()));
        }

        producer.Partitions.Should().Equal(Partitions);
        producer.SuperStream.Should().Be("s");
        broker.Stored.Should().HaveCount(300);
        var usage = broker.Stored.GroupBy(message => message.Text, StringComparer.Ordinal).ToArray();
        usage.Should()
            .HaveCount(100)
            .And.OnlyContain(group => group.Select(message => message.PublisherId).Distinct().Count() == 1);
        broker.Stored.Select(message => message.PublisherId).Distinct().Should().HaveCount(3);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheBrokerIsAskedOncePerBindingKeyAsync()
    {
        var broker = CreateBroker();
        broker.Script.Route = ["s-1"];
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateSuperStreamProducerAsync(
            new SuperStreamProducerOptions("s")
            {
                Router = new BindingKeyPartitionRouter(),
            });

        await producer.PublishAsync("eu", "a"u8.ToArray());
        await producer.PublishAsync("eu", "b"u8.ToArray());

        var question = broker.Connections.First()
            .Get(StreamCommandKey.Route)
            .Should()
            .ContainSingle()
            .Which.ReadRequest();
        question.Str().Should().Be("eu");
        question.Str().Should().Be("s");
        broker.Stored.Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AKeyWithoutAPartitionIsRejectedAndNotRememberedAsync()
    {
        var broker = CreateBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateSuperStreamProducerAsync(
            new SuperStreamProducerOptions("s")
            {
                Router = new BindingKeyPartitionRouter(),
            });

        await FluentActions.Awaiting(async () => await producer.PublishAsync("eu", "a"u8.ToArray()))
            .Should()
            .ThrowAsync<PublishRejectedException>()
            .WithMessage("*eu*");
        broker.Script.Route = ["s-0", "s-2"];
        await producer.PublishAsync("eu", "a"u8.ToArray());

        broker.Stored.Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ARouterCannotInventAPartitionAsync()
    {
        ReadOnlyMemory<string> route = new[]
        {
            "x",
        };
        var router = new Mock<IPartitionRouter>(MockBehavior.Strict);
        router.Setup(r => r.RouteAsync(It.IsAny<PartitionRoutingContext>(), It.IsAny<CancellationToken>()))
            .Returns(ValueTask.FromResult(route));
        var broker = CreateBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateSuperStreamProducerAsync(
            new SuperStreamProducerOptions("s")
            {
                Router = router.Object,
            });

        await FluentActions.Awaiting(async () => await producer.PublishAsync("k", "a"u8.ToArray()))
            .Should()
            .ThrowAsync<InvalidOperationException>()
            .WithMessage("*'x'*");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnUnknownSuperStreamIsReportedAsync()
    {
        var broker = new TestBroker();
        broker.Script.Codes[StreamCommandKey.Partitions] = 2;
        await using var client = broker.CreateClient();

        (await FluentActions.Awaiting(() => client.CreateSuperStreamProducerAsync(new SuperStreamProducerOptions("s")))
                .Should()
                .ThrowAsync<BrokerException>()).Which.Code.Should()
            .Be(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingWaitsForAPartitionThatIsStillOpenedAsync()
    {
        var gate = new TaskCompletionSource();
        var broker = CreateBroker();
        broker.Intercept = (
            peer,
            frame) =>
        {
            if (frame.Key == StreamCommandKey.PeerProperties
                && string.Equals(peer.Transport.RemoteEndpoint.Host, "node0", StringComparison.Ordinal))
            {
                _ = AnswerLaterAsync(peer, frame, gate.Task);
                return true;
            }

            return false;
        };
        var client = broker.CreateClient();
        var producer = await client.CreateSuperStreamProducerAsync(new SuperStreamProducerOptions("s"));
        await broker.WaitForConnectionAsync(1);
        await broker.Connections.ElementAt(1).WaitForAsync(StreamCommandKey.PeerProperties);

        var closing = Enumerable.Range(0, 5).Select(_ => producer.DisposeAsync().AsTask()).ToArray();
        gate.SetResult();
        await Task.WhenAll(closing);

        broker.Transports.OpenCount.Should().Be(1);
        await client.DisposeAsync();
        broker.Transports.OpenCount.Should().Be(0);
        producer.CloseReason.Should().BeOfType<ConnectionClosedException>().Which.IsClientInitiated.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OnePartitionThatCannotBeUsedDoesNotStopTheOthersAsync()
    {
        var broker = CreateBroker();
        broker.Script.MissingStreams["s-1"] = true;
        var attempts = new Dictionary<int, Exception?>();
        await using var client = broker.CreateClient(static options => options with
        {
            ReconnectPolicy = new Core.Resilience.ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(5),
                maxAttempts: 3),
        });
        await using var producer = await client.CreateSuperStreamProducerAsync(new SuperStreamProducerOptions("s"));

        for (var i = 0; i < 30; i++)
        {
            attempts[i] =
                await Record.ExceptionAsync(async () => await producer.PublishAsync(new string('k', i), new byte[1]));
        }

        attempts.Values.Should().Contain(error => error == null).And.Contain(error => error is HareException);
        var successes = attempts.Values.Count(error => error is null);
        broker.Stored.Should().HaveCount(successes);
    }

    private static TestBroker CreateBroker() =>
        new()
        {
            Script = new BrokerScript
            {
                Partitions = Partitions,
            },
        };

    private static async Task AnswerLaterAsync(
        BrokerConnection peer,
        ClientFrame frame,
        Task gate)
    {
        await gate;
        await Task.Delay(20);
        peer.AnswerNormally(frame);
    }
}
