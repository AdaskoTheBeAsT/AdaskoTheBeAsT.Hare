using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Channels;

public sealed class RequestTest
{
    private static readonly Amqp091ChannelOptions NoConfirms = new()
    {
        PublisherConfirms = false,
    };

    [Fact(Timeout = Limits.Test)]
    public async Task ReturnsTheAnswersOfTheBrokerAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        (await channel.QueueDeclareAsync("q")).Should().Be(new Amqp091QueueInfo("q", 5, 2));
        (await channel.QueueDeclarePassiveAsync("p")).Name.Should().Be("p");
        (await channel.QueuePurgeAsync("q")).Should().Be(3);
        (await channel.QueueDeleteAsync("q")).Should().Be(4);
        await channel.ExchangeDeclareAsync("e", Amqp091ExchangeType.Topic);
        await channel.ExchangeDeclarePassiveAsync("e");
        await channel.ExchangeBindAsync("e", "f", "k");
        await channel.ExchangeUnbindAsync("e", "f", "k");
        await channel.ExchangeDeleteAsync("e");
        await channel.QueueBindAsync("q", "e", "k");
        await channel.QueueUnbindAsync("q", "e", "k");
        await channel.QosAsync(5);
        await channel.RecoverAsync();
        (await channel.GetAsync("q")).Should().BeNull();
        channel.Number.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task MatchesManyConcurrentRequestsInOrderAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        var results = await Task.WhenAll(
            Enumerable.Range(0, 500)
                .Select(i => Task.Run(async () =>
                {
                    var name = Names.Of("queue", i);
                    return string.Equals((await channel.QueueDeclareAsync(name)).Name, name, StringComparison.Ordinal);
                })));

        results.Should().OnlyContain(isSame => isSame);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ATimeoutDoesNotConfuseLaterAnswersAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        await using var client = broker.CreateClient(
            o => o with
            {
                RequestTimeout = TimeSpan.FromSeconds(5),
            },
            timeProvider: time);
        await using var channel = await OpenAsync(client);
        broker.Ignore(MethodIds.QueuePurge);
        var slow = channel.QueuePurgeAsync("slow");
        await broker.Connection.WaitForAsync(MethodIds.QueuePurge);

        time.Advance(TimeSpan.FromSeconds(6));
        await slow.Invoking(t => t).Should().ThrowAsync<TimeoutException>().WithMessage("*queue.purge*5 seconds*");
        var next = channel.QueuePurgeAsync("next");
        await broker.Connection.WaitForAsync(MethodIds.QueuePurge, 2);
        broker.Connection.Send(Wire.Method(1, MethodIds.QueuePurgeOk, w => w.WriteUInt32(10)));
        broker.Connection.Send(Wire.Method(1, MethodIds.QueuePurgeOk, w => w.WriteUInt32(20)));

        (await next).Should().Be(20);
        channel.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CancelsTheConsumerOfAnAbandonedSubscriptionAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        broker.Ignore(MethodIds.BasicConsume);

        // A broker sends the messages that are on their way before it answers the cancel.
        broker.On(
            MethodIds.BasicCancel,
            static (
                connection,
                frame) =>
            {
                connection.Send(Wire.Delivery(frame.Channel, "late", 1, "in flight"u8.ToArray()));
                connection.Send(
                    Wire.Method(frame.Channel, MethodIds.BasicCancelOk, static w => w.WriteShortString("late")));
            });
        using var source = new CancellationTokenSource();
        var consuming = channel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "q",
                ConsumerTag = "late",
            },
            static (
                _,
                _) => throw new InvalidOperationException("No message may reach this handler."),
            source.Token);
        var request = await broker.Connection.WaitForAsync(MethodIds.BasicConsume);

        await source.CancelAsync();
        await consuming.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        broker.AcceptConsumer(broker.Connection, request);

        var cancel = await broker.Connection.WaitForAsync(MethodIds.BasicCancel);
        cancel.Arguments.ReadShortString().Should().Be("late");
        var nack = await broker.Connection.WaitForAsync(MethodIds.BasicNack);
        nack.Payload[4..].Should().Equal(0, 0, 0, 0, 0, 0, 0, 1, 0b10);
        channel.IsOpen.Should().BeTrue();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GivesAMessageBackThatArrivesAfterTheCallerLeftAsync(bool noAck)
    {
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log);
        await using var channel = await OpenAsync(client);
        broker.Ignore(MethodIds.BasicGet);
        using var source = new CancellationTokenSource();
        var getting = channel.GetAsync("q", noAck, source.Token);
        await broker.Connection.WaitForAsync(MethodIds.BasicGet);

        await source.CancelAsync();
        await getting.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        broker.Connection.Send(Wire.GetOk(1, 7, "late"u8.ToArray()));

        // The first answer comes after the late message, and the second request goes out after what that one caused.
        await channel.QueuePurgeAsync("q");
        await channel.QueuePurgeAsync("q");

        if (noAck)
        {
            broker.Connection.Sent(MethodIds.BasicNack).Should().BeEmpty();
            log.Texts(214).Should().ContainSingle();
        }
        else
        {
            broker.Connection.Sent(MethodIds.BasicNack)
                .Single()
                .Payload[4..]
                .Should()
                .Equal(0, 0, 0, 0, 0, 0, 0, 7, 0b10);
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReturnsAFetchedMessageAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        broker.On(
            MethodIds.BasicGet,
            (
                c,
                f) => c.Send(Wire.GetOk(f.Channel, 9, "hello"u8.ToArray(), messageCount: 3)));

        var result = await channel.GetAsync("q");

        result.Should().NotBeNull();
        (result.DeliveryTag, result.Exchange, result.RoutingKey, result.Redelivered, result.MessageCount)
            .Should()
            .Be((9UL, "exchange", "key", true, 3L));
        result.Body.ToArray().Should().Equal("hello"u8.ToArray());
        channel.Ack(9);
        channel.Invoking(c => c.Ack(9)).Should().Throw<InvalidOperationException>();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(MethodIds.QueuePurge)]
    [InlineData(MethodIds.QueueDeclare)]
    [InlineData(MethodIds.BasicConsume)]
    [InlineData(MethodIds.BasicGet)]
    [InlineData(MethodIds.BasicQos)]
    [InlineData(MethodIds.BasicRecover)]
    [InlineData(MethodIds.TxSelect)]
    [InlineData(MethodIds.TxCommit)]
    [InlineData(MethodIds.ChannelOpen)]
    [InlineData(MethodIds.ConnectionUpdateSecret)]
    public async Task ALostConnectionFailsEveryPendingCallAsync(uint method)
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync(NoConfirms);
        broker.Ignore(method);
        Task pending = method switch
        {
            MethodIds.QueuePurge => channel.QueuePurgeAsync("q"),
            MethodIds.QueueDeclare => channel.QueueDeclareAsync("q"),
            MethodIds.BasicConsume => channel.ConsumeAsync(
                new Amqp091ConsumerOptions
                {
                    Queue = "q",
                },
                static (
                    _,
                    _) => ValueTask.CompletedTask),
            MethodIds.BasicGet => channel.GetAsync("q"),
            MethodIds.BasicQos => channel.QosAsync(1),
            MethodIds.BasicRecover => channel.RecoverAsync(),
            MethodIds.TxSelect => channel.TxSelectAsync(),
            MethodIds.TxCommit => channel.TxCommitAsync(),
            MethodIds.ChannelOpen => connection.OpenChannelAsync(),
            _ => connection.UpdateSecretAsync("secret"),
        };
        await broker.Connection.WaitForAsync(method, method == MethodIds.ChannelOpen ? 2 : 1);

        broker.Connection.Drop();

        var error = await pending.Invoking(t => t).Should().ThrowAsync<ConnectionClosedException>();
        error.Which.IsClientInitiated.Should().BeFalse();
        channel.CloseReason.Should().NotBeNull();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACanceledTokenSendsNothingAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync();
        var before = broker.Connection.Frames.Count;
        var canceled = new CancellationToken(canceled: true);

        await channel.Invoking(c => c.QueuePurgeAsync("q", canceled)).Should().ThrowAsync<OperationCanceledException>();
        await channel.Invoking(c => c.RecoverAsync(canceled)).Should().ThrowAsync<OperationCanceledException>();
        await connection.Invoking(c => c.OpenChannelAsync(cancellationToken: canceled))
            .Should()
            .ThrowAsync<OperationCanceledException>();
        await connection.Invoking(c => c.UpdateSecretAsync("s", canceled))
            .Should()
            .ThrowAsync<OperationCanceledException>();
        await channel.Invoking(async c => await c.PublishAsync("e", "k", default, cancellationToken: canceled))
            .Should()
            .ThrowAsync<OperationCanceledException>();

        broker.Connection.Frames.Should().HaveCount(before);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABrokerErrorEndsOnlyTheChannelAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        await using var other = await connection.OpenChannelAsync();
        broker.On(
            MethodIds.QueueDeclare,
            (
                    c,
                    f) =>
                c.Send(Wire.Close(f.Channel, 404, "NOT_FOUND - no queue 'q'", MethodIds.QueueDeclare)));
        broker.Ignore(MethodIds.BasicGet);
        var get = channel.GetAsync("q");
        var declare = channel.QueueDeclarePassiveAsync("q");

        var error = (await declare.Invoking(t => t).Should().ThrowAsync<Amqp091BrokerException>()).Which;
        await get.Invoking(t => t).Should().ThrowAsync<Amqp091BrokerException>();

        (error.Code, error.Condition, error.ClassId, error.MethodId).Should().Be((404, "NOT_FOUND", 50, 10));
        channel.IsOpen.Should().BeFalse();
        channel.CloseReason.Should().BeSameAs(error);
        var late = await channel.Invoking(c => c.QueuePurgeAsync("q")).Should().ThrowAsync<ConnectionClosedException>();
        late.Which.InnerException.Should().BeSameAs(error);
        (await other.QueuePurgeAsync("q")).Should().Be(3);
        connection.IsOpen.Should().BeTrue();
        await broker.Connection.WaitForAsync(MethodIds.ChannelCloseOk);
        await channel.DisposeAsync();
        broker.Connection.Sent(MethodIds.ChannelClose).Should().BeEmpty();
        await using var next = await connection.OpenChannelAsync();
        next.Number.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task KeepsTheChannelNumberUntilTheBrokerConfirmsTheCloseAsync()
    {
        var broker = new TestBroker();
        broker.Ignore(MethodIds.ChannelClose);
        await using var client = broker.CreateClient(o => o with
        {
            CloseTimeout = TimeSpan.FromSeconds(2),
        });
        var connection = await client.GetConnectionAsync();
        var channel = await connection.OpenChannelAsync();
        var closing = channel.DisposeAsync().AsTask();
        await broker.Connection.WaitForAsync(MethodIds.ChannelClose);

        await using var second = await connection.OpenChannelAsync();
        second.Number.Should().Be(2);
        closing.IsCompleted.Should().BeFalse();

        // Both sides close at the same time, so each gets the close and the answer of the other.
        broker.Connection.Send(Wire.Close(1, 406, "PRECONDITION_FAILED"));
        await broker.Connection.WaitForAsync(MethodIds.ChannelCloseOk);
        closing.IsCompleted.Should().BeFalse();
        broker.Connection.Send(Wire.Method(1, MethodIds.ChannelCloseOk));
        await closing;

        await using var third = await connection.OpenChannelAsync();
        third.Number.Should().Be(1);
        broker.Answer(MethodIds.ChannelClose, MethodIds.ChannelCloseOk);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReservesTheNumberOfAChannelThatTheBrokerDidNotCloseAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log, timeProvider: time);
        var connection = await client.GetConnectionAsync();
        broker.Ignore(MethodIds.ChannelOpen);
        broker.Ignore(MethodIds.ChannelClose);
        var opening = connection.OpenChannelAsync();
        await broker.Connection.WaitForAsync(MethodIds.ChannelOpen);

        time.Advance(TimeSpan.FromSeconds(21));
        await opening.Invoking(t => t).Should().ThrowAsync<TimeoutException>();
        await broker.Connection.WaitForAsync(MethodIds.ChannelClose);
        await Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(1));
                return log.Texts(211).Length == 1;
            },
            "the client gave up on the close");

        broker.Answer(MethodIds.ChannelOpen, MethodIds.ChannelOpenOk, w => w.WriteLongString(string.Empty));
        broker.Answer(MethodIds.ChannelClose, MethodIds.ChannelCloseOk);
        (await connection.OpenChannelAsync()).Number.Should().Be(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RefusesMoreChannelsThanTheBrokerAllowsAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.ConnectionStartOk,
            (
                c,
                _) => c.Send(TestBroker.Tune(maxChannels: 40)));
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var channels = await Task.WhenAll(Enumerable.Range(0, 40).Select(_ => connection.OpenChannelAsync()));

        await connection.Invoking(c => c.OpenChannelAsync()).Should().ThrowAsync<InvalidOperationException>();
        await channels[7].DisposeAsync();

        channels.Select(channel => channel.Number).Order().Should().Equal(Enumerable.Range(1, 40));
        (await connection.OpenChannelAsync()).Number.Should().Be(channels[7].Number);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TransactionsNeedAChannelWithoutConfirmsAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        await channel.Invoking(c => c.TxSelectAsync()).Should().ThrowAsync<InvalidOperationException>();

        broker.Connection.Sent(MethodIds.TxSelect).Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ARollbackLetsDeliveriesBeSettledAgainAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await using var channel = await connection.OpenChannelAsync(NoConfirms);
        var tag = 0UL;
        broker.On(
            MethodIds.BasicGet,
            (
                c,
                f) => c.Send(Wire.GetOk(f.Channel, ++tag, [])));
        await channel.TxSelectAsync();
        await channel.GetAsync("q");
        await channel.GetAsync("q");
        await channel.PublishAsync("e", "k", "in transaction"u8.ToArray());

        channel.Ack(2, multiple: true);
        channel.Invoking(c => c.Ack(1)).Should().Throw<InvalidOperationException>();
        await channel.TxRollbackAsync();
        channel.Ack(1);
        await channel.TxCommitAsync();
        await channel.TxRollbackAsync();
        channel.Invoking(c => c.Ack(1)).Should().Throw<InvalidOperationException>();
        channel.Nack(2);

        broker.Connection.Messages.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RecoverForgetsTheDeliveriesOfThePastAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        broker.On(
            MethodIds.BasicGet,
            (
                c,
                f) => c.Send(Wire.GetOk(f.Channel, 1, [])));
        broker.Ignore(MethodIds.BasicRecover);
        var handled = 0;
        await channel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "q",
            },
            (
                _,
                _) =>
            {
                Interlocked.Increment(ref handled);
                return ValueTask.CompletedTask;
            });
        await channel.GetAsync("q");
        var recovering = channel.RecoverAsync();
        await broker.Connection.WaitForAsync(MethodIds.BasicRecover);

        var subscription = broker.Subscriptions.Single();
        subscription.Deliver(2, "sent before the broker saw the request");
        broker.Connection.Send(Wire.Method(1, MethodIds.BasicRecoverOk));
        subscription.Deliver(3, "sent again");
        await recovering;
        await broker.Connection.WaitForAsync(MethodIds.BasicAck);

        handled.Should().Be(1);
        broker.Connection.Sent(MethodIds.BasicAck).Single().Payload[11].Should().Be(3);
        channel.Invoking(c => c.Ack(1)).Should().Throw<InvalidOperationException>();
    }

    private static async Task<Amqp091Channel> OpenAsync(Amqp091Client client) =>
        await (await client.GetConnectionAsync()).OpenChannelAsync();
}
