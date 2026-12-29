using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Resilience;

public sealed class TopologyTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task RunsBeforeAnythingElseAfterEveryConnectAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient(static options => options with
        {
            Topology = DeclareAsync,
        });
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "q",
            },
            new HandlerGate().HandleAsync);

        for (var i = 1; i <= 3; i++)
        {
            var subscription = await broker.WaitForSubscriptionAsync(i);
            subscription.Connection.Frames
                .Select(frame => frame.Method)
                .Where(method => method is MethodIds.QueueDeclare or MethodIds.ExchangeDeclare or MethodIds.QueueBind
                    or MethodIds.ChannelClose or MethodIds.BasicConsume)
                .Should()
                .Equal(
                    MethodIds.ExchangeDeclare,
                    MethodIds.QueueDeclare,
                    MethodIds.QueueBind,
                    MethodIds.ChannelClose,
                    MethodIds.BasicConsume);
            subscription.Connection.Drop();
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ARefusedTopologyFailsTheConnectAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.ExchangeDeclare,
            static (
                    connection,
                    frame) =>
                connection.Send(
                    Wire.Close(frame.Channel, 406, "PRECONDITION_FAILED - inequivalent arg", frame.Method)));
        await using var client = broker.CreateClient(static options => options with
        {
            Topology = DeclareAsync,
        });

        (await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<Amqp091BrokerException>())
            .Which.Code.Should()
            .Be(406);

        broker.Connections.Should().ContainSingle();
        await broker.Connection.Ended;
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ALostConnectionDuringTheTopologyIsTriedAgainAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.QueueBind,
            static (
                connection,
                frame) =>
            {
                if (connection.Index < 2)
                {
                    connection.Drop();
                }
                else
                {
                    connection.Send(Wire.Method(frame.Channel, MethodIds.QueueBindOk));
                }
            });
        await using var client = broker.CreateClient(static options => options with
        {
            Topology = DeclareAsync,
        });

        await client.ConnectAsync();

        broker.Connections.Should().HaveCount(3);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ConfiguresOnAShortLivedChannelAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();

        await client.ConfigureTopologyAsync(DeclareAsync, CancellationToken.None);
        await client
            .Invoking(c => c.ConfigureTopologyAsync(
                static (
                    _,
                    _) => throw new InvalidOperationException("no"),
                CancellationToken.None))
            .Should()
            .ThrowAsync<InvalidOperationException>();

        broker.Connection.Sent(MethodIds.ChannelOpen).Should().HaveCount(2);
        broker.Connection.Sent(MethodIds.ChannelClose).Should().HaveCount(2);
        broker.Connection.Sent(MethodIds.ConfirmSelect).Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnErrorInTheFunctionIsNotHiddenAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient(static options => options with
        {
            ReconnectPolicy = new NoRetryPolicy(),
            Topology = static (
                _,
                _) => throw new InvalidOperationException("mistake"),
        });

        var error = (await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<Exception>()).Which;

        (error as InvalidOperationException ?? (error as HareException)?.InnerException)
            .Should()
            .BeOfType<InvalidOperationException>()
            .Which.Message.Should()
            .Be("mistake");
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AFunctionThatHangsDoesNotBlockTheCloseAsync()
    {
        var started = new TaskCompletionSource();
        var broker = new TestBroker();
        var client = broker.CreateClient(options => options with
        {
            Topology = async (
                _,
                _) =>
            {
                started.SetResult();
                await new TaskCompletionSource().Task;
            },
        });
        var connecting = client.ConnectAsync();
        await started.Task;

        await client.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<ObjectDisposedException>();
    }

    private static async ValueTask DeclareAsync(
        IAmqp091Topology topology,
        CancellationToken cancellationToken)
    {
        await topology.ExchangeDeclareAsync("e", Amqp091ExchangeType.Topic, cancellationToken: cancellationToken);
        await topology.QueueDeclareAsync("q", cancellationToken: cancellationToken);
        await topology.QueueBindAsync("q", "e", "#", cancellationToken: cancellationToken);
    }
}
