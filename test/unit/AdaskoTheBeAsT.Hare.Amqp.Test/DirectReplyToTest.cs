using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Verifies RabbitMQ AMQP 1.0 direct reply-to RPC (<see cref="AmqpRequester"/> and <see cref="AmqpResponder"/>).</summary>
public sealed class DirectReplyToTest
{
    private const int TestTimeout = 10_000;

    [Fact(Timeout = TestTimeout)]
    public async Task RequesterAttachesDynamicVolatileQueueAndExposesReplyToAddressAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        await using var client = broker.CreateClient();
        await using var requester = await client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("rpc"),
            },
            ct);

        requester.ReplyToAddress.Should().StartWith("/queues/amq.rabbitmq.reply-to.");
        var attach = broker.Connection.GetFrames(PerformativeCode.Attach)
            .Single(frame => frame[2].AsBoolean());
        var source = attach[5].AsDescribed().Value.AsList();

        attach[3].AsInt64().Should().Be(1, "direct reply-to receiver uses snd-settle-mode=settled");
        source[0].IsNull.Should().BeTrue();
        source[1].AsInt64().Should().Be(0);
        source[2].AsString().Should().Be("link-detach");
        source[3].AsInt64().Should().Be(0);
        source[4].AsBoolean().Should().BeTrue();
        source[10].AsList().Select(v => v.AsString()).Should().Equal("rabbitmq:volatile-queue");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RequesterAndResponderExchangeCorrelatedRepliesConcurrentlyAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        WireBrokerRouting(broker);
        await using var client = broker.CreateClient();
        await using var responder = await client.CreateResponderAsync(
            new AmqpResponderOptions("rpc")
            {
                Concurrency = 4,
            },
            static async (
                delivery,
                token) =>
            {
                var text = Encoding.UTF8.GetString(delivery.Body.Span);
                if (string.Equals(text, "slow", StringComparison.Ordinal))
                {
                    await Task.Delay(30, token);
                }

                return new AmqpMessage(Encoding.UTF8.GetBytes($"reply:{text}"))
                {
                    ApplicationProperties = new AmqpMap
                    {
                        ["ok"] = true,
                    },
                };
            },
            ct);
        await using var requester = await client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("rpc"),
            },
            ct);

        var slowTask = requester.RequestAsync("slow"u8.ToArray(), ct);
        var fastTask = requester.RequestAsync("fast"u8.ToArray(), ct);

        var fastReply = await fastTask;
        var slowReply = await slowTask;

        Encoding.UTF8.GetString(fastReply.Body.Span).Should().Be("reply:fast");
        Encoding.UTF8.GetString(slowReply.Body.Span).Should().Be("reply:slow");
        fastReply.ApplicationProperties!["ok"].AsBoolean().Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RequesterPreservesExplicitGuidCorrelationIdAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        WireBrokerRouting(broker);
        await using var client = broker.CreateClient();
        await using var responder = await client.CreateResponderAsync(
            new AmqpResponderOptions("rpc"),
            static (
                _,
                _) => ValueTask.FromResult<AmqpMessage?>(new AmqpMessage("pong"u8.ToArray())),
            ct);
        await using var requester = await client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("rpc"),
            },
            ct);

        var id = Guid.NewGuid();
        var request = new AmqpMessage("ping"u8.ToArray())
        {
            Properties = new AmqpProperties
            {
                CorrelationId = id,
            },
        };

        var reply = await requester.RequestAsync(request, ct);

        Encoding.UTF8.GetString(reply.Body.Span).Should().Be("pong");
        reply.Properties!.CorrelationId.AsGuid().Should().Be(id);
        request.Properties.ReplyTo.Should().BeNull("original request object must not be mutated");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RequestRejectedByBrokerFailsImmediatelyWithoutWaitingForTimeoutAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct)
        {
            AcceptsMessages = false,
            Interceptor = (
                connection,
                frame) =>
            {
                if (frame.Code != PerformativeCode.Transfer)
                {
                    return false;
                }

                connection.Handle(frame);
                var link = connection.Links.Single(l => l.Channel == frame.Channel && l.IsClientSender);
                connection.Settle(link, (uint)frame[1].AsInt64(), last: null, PerformativeCode.Released);
                return true;
            },
        };
        await using var client = broker.CreateClient();
        await using var requester = await client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("missing"),
                RequestTimeout = TimeSpan.FromMinutes(1),
            },
            ct);

        var call = () => requester.RequestAsync("hello"u8.ToArray(), ct);

        var exception = await call.Should().ThrowAsync<AmqpPublishRejectedException>();
        exception.Which.Outcome.Should().Be(AmqpOutcome.Released);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RequestTimesOutWhenNoReplyArrivesAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var time = new FakeTimeProvider();
        var broker = new FakeBroker(ct);
        await using var client = broker.CreateClient(timeProvider: time);
        await using var requester = await client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("rpc"),
                RequestTimeout = TimeSpan.FromSeconds(5),
            },
            ct);

        var pending = requester.RequestAsync("hello"u8.ToArray(), ct);
        while (broker.Connection.Messages.IsEmpty)
        {
            await Task.Delay(5, ct);
        }

        time.Advance(TimeSpan.FromSeconds(6));

        var act = async () => await pending;
        await act.Should().ThrowAsync<TimeoutException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConnectionDropFailsInFlightRequestAndReconnectsWithNewDynamicAddressAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        WireBrokerRouting(broker);
        await using var client = broker.CreateClient();
        await using var requester = await client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("rpc"),
            },
            ct);

        var firstAddress = requester.ReplyToAddress!;
        var inFlight = requester.RequestAsync("lost"u8.ToArray(), ct);
        while (broker.Connection.Messages.IsEmpty)
        {
            await Task.Delay(5, ct);
        }

        broker.Connection.Transport.Broker.Close();
        var awaitLost = async () => await inFlight;
        await awaitLost.Should().ThrowAsync<HareException>();

        while (broker.Connections.Count < 2
               || string.Equals(requester.ReplyToAddress, firstAddress, StringComparison.Ordinal))
        {
            await Task.Delay(5, ct);
        }

        requester.ReplyToAddress.Should().NotBe(firstAddress);
        await using var responder = await client.CreateResponderAsync(
            new AmqpResponderOptions("rpc"),
            static (
                _,
                _) => ValueTask.FromResult<AmqpMessage?>(new AmqpMessage("recovered"u8.ToArray())),
            ct);

        var reply = await requester.RequestAsync("after"u8.ToArray(), ct);
        Encoding.UTF8.GetString(reply.Body.Span).Should().Be("recovered");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BrokerReturningNoDynamicReplyAddressRefusesAttachAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct)
        {
            Interceptor = (
                connection,
                frame) =>
            {
                if (frame.Code != PerformativeCode.Attach
                    || !frame[2].AsBoolean())
                {
                    return false;
                }

                connection.Send(
                    frame.Channel,
                    PerformativeCode.Attach,
                    frame[0],
                    frame[1],
                    false,
                    frame[3],
                    frame[4],
                    frame[5],
                    frame[6],
                    AmqpValue.Null,
                    AmqpValue.Null,
                    0u);
                return true;
            },
        };
        await using var client = broker.CreateClient(o => o with
        {
            ReconnectPolicy = new NoReconnectPolicy(),
        });

        var create = () => client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("rpc"),
            },
            ct);

        await create.Should().ThrowAsync<HareProtocolException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ResponderReturningNullSendsNoReplyAndExplicitReplyQueueWorksAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        WireBrokerRouting(broker);
        await using var client = broker.CreateClient();
        await using var responder = await client.CreateResponderAsync(
            new AmqpResponderOptions("oneway"),
            (
                _,
                _) =>
            {
                handled.TrySetResult();
                return ValueTask.FromResult<AmqpMessage?>(null);
            },
            ct);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("oneway"),
            },
            ct);

        await publisher.PublishAsync("fire"u8.ToArray(), ct);
        await handled.Task.WaitAsync(ct);

        await using var explicitRequester = await client.CreateRequesterAsync(
            new AmqpRequesterOptions
            {
                Address = AmqpAddress.Queue("oneway"),
                ReplyToAddress = AmqpAddress.Queue("my-replies"),
            },
            ct);
        explicitRequester.ReplyToAddress.Should().Be("/queues/my-replies");
    }

    [Fact]
    public void OptionsValidationRejectsInvalidValues()
    {
        var badCredit = () => new AmqpRequesterOptions
        {
            Credit = 0,
        }.Validate();
        var badTimeout = () => new AmqpRequesterOptions
        {
            RequestTimeout = TimeSpan.Zero,
        }.Validate();
        var badResponderCredit = () => new AmqpResponderOptions("q")
        {
            Credit = 0,
        }.Validate();
        var badResponderConcurrency = () => new AmqpResponderOptions("q")
        {
            Concurrency = 0,
        }.Validate();

        badCredit.Should().Throw<ArgumentOutOfRangeException>();
        badTimeout.Should().Throw<ArgumentOutOfRangeException>();
        badResponderCredit.Should().Throw<ArgumentOutOfRangeException>();
        badResponderConcurrency.Should().Throw<ArgumentOutOfRangeException>();
    }

    private static void WireBrokerRouting(FakeBroker broker)
    {
        var seenCount = new ConcurrentDictionary<BrokerConnection, int>();
        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Transfer)
            {
                return false;
            }

            connection.Handle(frame);
            var messages = connection.Messages.ToArray();
            var previous = seenCount.GetOrAdd(connection, 0);
            if (messages.Length <= previous)
            {
                return true;
            }

            seenCount[connection] = messages.Length;
            for (var i = previous; i < messages.Length; i++)
            {
                RouteMessage(connection, messages[i]);
            }

            return true;
        };
    }

    private static void RouteMessage(
        BrokerConnection connection,
        BrokerMessage message)
    {
        var view = AmqpMessageView.Parse(message.Encoded);
        var destination = message.Link.Address ?? view.GetProperties()?.To;
        if (string.IsNullOrEmpty(destination))
        {
            return;
        }

        var target = connection.Links.FirstOrDefault(link =>
            !link.IsClientSender && string.Equals(link.Address, destination, StringComparison.Ordinal));
        if (target is not null)
        {
            connection.DeliverEncoded(target, message.Encoded.ToArray(), isSettled: target.IsDynamicSource);
        }
    }
}
