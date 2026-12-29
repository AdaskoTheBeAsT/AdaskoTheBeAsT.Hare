using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Resilience;

public sealed class PublisherTest
{
    private static readonly byte[] Body = "body"u8.ToArray();

    [Fact(Timeout = Limits.Test)]
    public async Task PublishesOnOneChannelAsync()
    {
        var broker = new TestBroker();
        using var metrics = new MetricRecorder();
        await using var client = new Amqp091Client(broker.CreateOptions(), meterFactory: metrics);
        await using var publisher = client.CreatePublisher();
        broker.Connections.Should().BeEmpty();

        await Task.WhenAll(
            Enumerable.Range(0, 100)
                .Select(i =>
                    Task.Run(async () => await publisher.PublishAsync("e", Names.Of("k", i), Body))));
        await publisher.PublishAsync(CreateBatch(50));
        broker.OnMessage = static (
            c,
            m) => c.Send(Wire.Answer(m.Channel, isAccepted: false, m.Sequence));
        await publisher.Invoking(async p => await p.PublishAsync("e", "k", Body))
            .Should()
            .ThrowAsync<PublishRejectedException>();

        broker.Connection.Sent(MethodIds.ChannelOpen).Should().ContainSingle();
        broker.Connection.Messages.Should().HaveCount(151);
        metrics[HareDiagnosticNames.MessagesPublished].Should().Be(151);
        metrics[HareDiagnosticNames.MessagesConfirmed].Should().Be(150);
        metrics[HareDiagnosticNames.MessagesRejected].Should().Be(1);
        metrics[HareDiagnosticNames.ConnectionsOpen].Should().Be(1);
        metrics[HareDiagnosticNames.ConnectionsLost].Should().Be(0);
        await client.DisposeAsync();
        metrics[HareDiagnosticNames.ConnectionsOpen].Should().Be(0);
        metrics[HareDiagnosticNames.ConnectionsLost].Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsAnUnknownOutcomeAndGoesOnAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        await using var publisher = client.CreatePublisher();
        var single = publisher.PublishAsync("e", "single", Body).AsTask();
        await (await broker.WaitForConnectionAsync(1)).WaitForMessagesAsync(1);
        var batch = publisher.PublishAsync(CreateBatch(3)).AsTask();
        await broker.Connection.WaitForMessagesAsync(4);

        broker.OnMessage = new TestBroker().OnMessage;
        broker.Connection.Drop();

        await single.Invoking(t => t).Should().ThrowAsync<PublishOutcomeUnknownException>();
        await batch.Invoking(t => t).Should().ThrowAsync<PublishOutcomeUnknownException>();
        await publisher.PublishAsync("e", "next", Body);
        broker.Connections.Last().Messages.Select(m => m.RoutingKey).Should().Equal("next");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task SendsUnconfirmedMessagesAgainWhenAskedToAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                connection,
                message) =>
            {
                if (connection.Index < 3)
                {
                    connection.Drop();
                    return;
                }

                connection.Send(Wire.Answer(message.Channel, isAccepted: true, message.Sequence));
            },
        };
        await using var client = broker.CreateClient();
        await using var publisher = client.CreatePublisher(
            new Amqp091PublisherOptions
            {
                RepublishUnconfirmed = true,
            });

        await publisher.PublishAsync("e", "single", Body);
        broker.Connections.Should().HaveCount(4);
        await publisher.PublishAsync(CreateBatch(10));

        broker.Connections.Last().Messages.Should().HaveCount(11);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task MessagesWaitForTheConnectionAsync()
    {
        var broker = new TestBroker();
        var greeting = broker.OnGreeting;
        broker.OnGreeting = static connection => connection.Drop();
        await using var client = broker.CreateClient();
        await using var publisher = client.CreatePublisher();
        using var stop = new CancellationTokenSource();

        var publishing = publisher.PublishAsync("e", "k", Body).AsTask();
        var canceled = publisher.PublishAsync("e", "canceled", Body, cancellationToken: stop.Token).AsTask();
        await broker.WaitForConnectionAsync(3);
        publishing.IsCompleted.Should().BeFalse();
        await stop.CancelAsync();
        await canceled.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        broker.OnGreeting = greeting;

        await publishing;
        broker.Connections.Last().Messages.Select(m => m.RoutingKey).Should().Equal("k");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task MessagesThatWaitForAPlaceMoveToTheNextConnectionAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                _,
                _) =>
            {
            },
        };
        await using var client = broker.CreateClient();
        await using var publisher = client.CreatePublisher(
            new Amqp091PublisherOptions
            {
                MaxUnconfirmed = 1,
            });
        var sent = publisher.PublishAsync("e", "sent", Body).AsTask();
        await (await broker.WaitForConnectionAsync(1)).WaitForMessagesAsync(1);
        var waiting = publisher.PublishAsync("e", "second", Body).AsTask();

        broker.OnMessage = new TestBroker().OnMessage;
        broker.Connection.Drop();

        await sent.Invoking(t => t).Should().ThrowAsync<PublishOutcomeUnknownException>();
        await waiting;
        broker.Connections.Last().Messages.Select(m => m.RoutingKey).Should().Equal("second");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABrokerErrorCostsOnlyTheChannelAsync()
    {
        var broker = new TestBroker
        {
            OnMessage = static (
                connection,
                message) => connection.Send(
                message.Exchange.Length == 0
                    ? Wire.Answer(message.Channel, isAccepted: true, message.Sequence)
                    : Wire.Close(message.Channel, 404, "NOT_FOUND - no exchange", MethodIds.BasicPublish)),
        };
        await using var client = broker.CreateClient();
        await using var publisher = client.CreatePublisher(
            new Amqp091PublisherOptions
            {
                RepublishUnconfirmed = true,
            });

        for (var i = 0; i < 3; i++)
        {
            (await publisher.Invoking(async p => await p.PublishAsync("missing", "k", Body))
                    .Should()
                    .ThrowAsync<Amqp091BrokerException>()).Which.Code.Should()
                .Be(404);
            await publisher.PublishAsync(string.Empty, "k", Body);
        }

        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task FailsWhenThePolicyGivesUpAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = static connection => connection.Drop(),
        };
        await using var client = broker.CreateClient(static options => options with
        {
            ReconnectPolicy = new NoRetryPolicy(),
        });
        await using var publisher = client.CreatePublisher();

        await publisher.Invoking(async p => await p.PublishAsync("e", "k", Body))
            .Should()
            .ThrowAsync<ConnectionClosedException>();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DisposeEndsMessagesThatWaitForTheConnectionAsync(bool disposesTheClient)
    {
        var broker = new TestBroker
        {
            OnGreeting = static _ => { },
        };
        var client = broker.CreateClient();
        await using (client)
        {
            var publisher = client.CreatePublisher();
            var publishing = publisher.PublishAsync("e", "k", Body).AsTask();
            await broker.WaitForConnectionAsync(1);

            await (disposesTheClient ? client.DisposeAsync() : publisher.DisposeAsync());
            await publisher.DisposeAsync();

            await publishing.Invoking(t => t).Should().ThrowAsync<ObjectDisposedException>();
            await publisher.Invoking(async p => await p.PublishAsync("e", "k", Body))
                .Should()
                .ThrowAsync<ObjectDisposedException>();
        }

        broker.Transports.OpenCount.Should().Be(0);
        client.Invoking(c => c.CreatePublisher()).Should().Throw<ObjectDisposedException>();
    }

    private static Amqp091OutgoingMessage[] CreateBatch(int count) =>
        [.. Enumerable.Range(0, count).Select(i => new Amqp091OutgoingMessage("e", Names.Of("k", i), Body))];
}
