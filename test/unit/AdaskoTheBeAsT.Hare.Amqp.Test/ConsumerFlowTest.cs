using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Link credit, session window and concurrency of a consumer.</summary>
public sealed class ConsumerFlowTest
{
    private const int TestTimeout = 30_000;
    private const string Address = "/queues/q";

    private static readonly AmqpConsumerOptions FromQueue = new("q");
    private static readonly byte[] Body = [1, 2, 3];

    [Fact(Timeout = TestTimeout)]
    public async Task CreditIsRenewedAfterHalfOfItAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        using var permits = new SemaphoreSlim(0);
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Credit = 10,
            },
            async (
                _,
                cancellationToken) => await permits.WaitAsync(cancellationToken));
        var link = broker.Connection.GetLink(Address);
        await WaitForFlowsAsync(broker, 1);
        for (var i = 0; i < 10; i++)
        {
            broker.Connection.Deliver(link, new AmqpMessage(Body));
        }

        permits.Release(4);
        await Eventually.TrueAsync(() => CountSettled(broker) == 4, "four messages are settled");
        broker.Connection.GetFrames(PerformativeCode.Flow).Should().ContainSingle();
        permits.Release();
        await WaitForFlowsAsync(broker, 2);

        var flows = broker.Connection.GetFrames(PerformativeCode.Flow);
        flows[0][5].AsInt64().Should().Be(0);
        flows[0][6].AsInt64().Should().Be(10);
        flows[1][5].AsInt64().Should().Be(10);
        flows[1][6].AsInt64().Should().Be(5);
        permits.Release(5);
        await WaitForFlowsAsync(broker, 3);
        broker.Connection.GetFrames(PerformativeCode.Flow)[2][6].AsInt64().Should().Be(10);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BrokerThatIgnoresTheCreditIsDisconnectedAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var release = new TaskCompletionSource();
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Credit = 2,
            },
            async (
                _,
                _) => await release.Task);
        var first = broker.Connection;

        for (var i = 0; i < 3; i++)
        {
            first.Deliver(first.GetLink(Address), new AmqpMessage(Body));
        }

        await connection.Completion;
        connection.CloseReason.Should().BeOfType<HareProtocolException>();
        release.SetResult();
        await Eventually.TrueAsync(
            () => broker.Connections.Count > 1 && broker.Connection.Links.Count == 1,
            "it attaches again");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task AbortedMessageGivesItsCreditBackAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var bodies = new ConcurrentQueue<byte[]>();
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Credit = 2,
            },
            (
                delivery,
                _) =>
            {
                bodies.Enqueue(delivery.Body.ToArray());
                return ValueTask.CompletedTask;
            });
        var link = broker.Connection.GetLink(Address);

        broker.Connection.Send(link.Channel, PerformativeCode.Transfer, link.Handle, 0u, Body, 0u, false, true);
        broker.Connection.Send(
            link.Channel,
            PerformativeCode.Transfer,
            link.Handle,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            false,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            true);
        await WaitForFlowsAsync(broker, 2);
        broker.Connection.GetFrames(PerformativeCode.Flow)[1][5].AsInt64().Should().Be(1);
        broker.Connection.GetFrames(PerformativeCode.Flow)[1][6].AsInt64().Should().Be(2);

        broker.Connection.Deliver(link, new AmqpMessage(Body));
        await Eventually.TrueAsync(() => !bodies.IsEmpty, "the next message arrives");
        bodies.Should().ContainSingle().Which.Should().Equal(Body);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task EchoIsAnsweredWithTheStateAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var release = new TaskCompletionSource();
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Credit = 10,
            },
            async (
                _,
                _) => await release.Task);
        var link = broker.Connection.GetLink(Address);
        await WaitForFlowsAsync(broker, 1);
        broker.Connection.Deliver(link, new AmqpMessage(Body));

        broker.Connection.SendCredit(link, 10, 100, echo: true);
        await WaitForFlowsAsync(broker, 2);
        broker.Connection.Send(
            link.Channel,
            PerformativeCode.Flow,
            0u,
            100u,
            1u,
            100u,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            false,
            true);
        await WaitForFlowsAsync(broker, 3);

        var flows = broker.Connection.GetFrames(PerformativeCode.Flow);
        flows[1][5].AsInt64().Should().Be(1);
        flows[1][6].AsInt64().Should().Be(9);
        flows[2][4].IsNull.Should().BeTrue("the question was about the session");
        flows[2][0].AsInt64().Should().Be(1);
        release.SetResult();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task HandlersRunAtTheSameTimeUpToTheLimitAsync()
    {
        const int Limit = 4;
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var release = new TaskCompletionSource();
        var started = 0;
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Concurrency = Limit,
            },
            async (
                _,
                _) =>
            {
                Interlocked.Increment(ref started);
                await release.Task;
            });
        for (var i = 0; i < 10; i++)
        {
            broker.Connection.Deliver(broker.Connection.GetLink(Address), new AmqpMessage(Body));
        }

        await Eventually.TrueAsync(() => Volatile.Read(ref started) == Limit, "the handlers start");

        // Waiting handlers do not stop the connection.
        await client.Management.DeleteQueueAsync("barrier");
        Volatile.Read(ref started).Should().Be(Limit);
        release.SetResult();
        await Eventually.TrueAsync(() => CountSettled(broker) == 10, "all messages are settled");
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task NumbersWrapAroundAsync(int parts)
    {
        const int Count = 1_500;
        const uint Start = uint.MaxValue - 700;
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            InitialSequenceNumber = Start,
        };
        await using var client = broker.CreateClient();
        var sum = 0;
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Credit = 2_000,
            },
            (
                delivery,
                _) =>
            {
                sum += delivery.Body.Length;
                return ValueTask.CompletedTask;
            });
        var link = broker.Connection.GetLink(Address);
        await Eventually.TrueAsync(() => link.Credit == 2_000, "the client gives credit");

        for (var i = 0; i < Count; i++)
        {
            broker.Connection.Deliver(link, new AmqpMessage(Body), parts: parts);
        }

        await Eventually.TrueAsync(() => CountSettled(broker) == Count, "all messages are settled");
        sum.Should().Be(Count * Body.Length);
        var flows = broker.Connection.GetFrames(PerformativeCode.Flow);
        flows[0][0].AsInt64().Should().Be(Start);
        var received = unchecked((uint)flows[^1][0].AsInt64() - Start);
        received.Should().BeInRange(1_024, (uint)(Count * parts), "the client reports the frames it got");
        var last = broker.Connection.GetFrames(PerformativeCode.Disposition)[^1];
        last[2].AsInt64().Should().Be(unchecked(Start + Count - 1));
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ActiveStateIsReportedAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var states = new ConcurrentQueue<bool>();
        await using (await client.ConsumeAsync(
                         FromQueue with
                         {
                             OnActiveChanged = (
                                 isActive,
                                 _) =>
                             {
                                 states.Enqueue(isActive);
                                 return ValueTask.CompletedTask;
                             },
                         },
                         (
                             _,
                             _) => ValueTask.CompletedTask))
        {
            var link = broker.Connection.GetLink(Address);
            broker.Connection.Send(
                link.Channel,
                PerformativeCode.Flow,
                0u,
                100u,
                0u,
                100u,
                link.Handle,
                AmqpValue.Null,
                0u,
                AmqpValue.Null,
                false,
                false,
                new AmqpMap
                {
                    ["rabbitmq:active"] = true,
                });
            await Eventually.TrueAsync(() => states.Count == 1, "the state is reported");
        }

        states.Should().Equal(true, false);
    }

    private static int CountSettled(FakeBroker broker) =>
        broker.Connection.GetFrames(PerformativeCode.Disposition)
            .Sum(frame => (int)unchecked((uint)frame[2].AsInt64() - (uint)frame[1].AsInt64() + 1));

    private static Task WaitForFlowsAsync(
        FakeBroker broker,
        int count) =>
        Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Flow).Count >= count,
            "the client sends its state");
}
