using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

public sealed class ManagementTest
{
    private const int TestTimeout = 30_000;

    [Fact(Timeout = TestTimeout)]
    public async Task RequestHasTheDocumentedShapeAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();

        var info = await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = "a/b ü",
            });

        info.MessageCount.Should().Be(3);
        var links = broker.Connection.GetFrames(PerformativeCode.Attach);
        links.Select(link => link[0].AsString()).Should().Equal("management-link-pair", "management-link-pair");
        links.Select(link => link[2].AsBoolean()).Should().Equal(false, true);
        links.Should().OnlyContain(link => link[13].AsMap()["paired"].AsBoolean() && link[3].AsInt64() == 1);
        var request = AmqpMessageView.Parse(broker.Connection.Messages.Single().Encoded);
        var properties = request.GetProperties()!;
        properties.MessageId.Kind.Should().Be(AmqpValueKind.String);
        properties.To.Should().Be("/queues/a%2Fb%20%C3%BC");
        properties.Subject.Should().Be("PUT");
        properties.ReplyTo.Should().Be("$me");
        request.ValueBody.AsMap()["durable"].AsBoolean().Should().BeTrue();
        request.ValueBody.AsMap()["arguments"].AsMap()["x-queue-type"].AsString().Should().Be("classic");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task EveryOperationUsesItsPathAsync()
    {
        var requests = new List<string>();
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Answer = (
                method,
                path,
                _) =>
            {
                requests.Add($"{method} {path}");
                return method switch
                {
                    "GET" => new BrokerResponse(
                        200,
                        AmqpValue.FromList(
                            new AmqpMap
                            {
                                ["arguments"] = new AmqpMap
                                {
                                    ["n"] = 2,
                                },
                                ["location"] = "/bindings/two",
                            },
                            new AmqpMap
                            {
                                ["arguments"] = new AmqpMap
                                {
                                    ["n"] = 1,
                                },
                                ["location"] = "/bindings/one",
                            })),
                    "DELETE" => new BrokerResponse(
                        200,
                        new AmqpMap
                        {
                            ["message_count"] = 7UL,
                        }),
                    _ => new BrokerResponse(204),
                };
            },
        };
        await using var client = broker.CreateClient();
        var management = client.Management;

        (await management.DeleteQueueAsync("q")).Should().Be(7);
        (await management.PurgeQueueAsync("q")).Should().Be(7);
        await management.DeclareExchangeAsync(new AmqpExchangeDefinition("e"));
        await management.DeleteExchangeAsync("e");
        await management.BindQueueAsync("q", "e", "k");
        await management.BindExchangeAsync("d", "e", "k");
        await management.UnbindQueueAsync("q", "e", "k 1");
        await management.UnbindExchangeAsync("d", "e");
        await management.UnbindQueueAsync(
            "q",
            "e",
            "k",
            new AmqpMap
            {
                ["n"] = 1,
            });

        requests.Should()
            .Equal(
                "DELETE /queues/q",
                "DELETE /queues/q/messages",
                "PUT /exchanges/e",
                "DELETE /exchanges/e",
                "POST /bindings",
                "POST /bindings",
                "DELETE /bindings/src=e;dstq=q;key=k%201;args=",
                "DELETE /bindings/src=e;dste=d;key=;args=",
                "GET /bindings?src=e&dstq=q&key=k",
                "DELETE /bindings/one");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ErrorAnswerBecomesABrokerExceptionAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Answer = static (
                _,
                _,
                _) => new BrokerResponse(409, "inequivalent arg 'durable'"),
        };
        await using var client = broker.CreateClient();

        var declare = () => client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = "q",
            });

        var error = (await declare.Should().ThrowAsync<BrokerException>()).Which;
        error.Code.Should().Be(409);
        error.IsTransient.Should().BeFalse();
        error.Message.Should().Contain("inequivalent arg 'durable'");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task AnswersAreMatchedByCorrelationIdAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Answer = static (
                _,
                _,
                _) => null,
        };
        await using var client = broker.CreateClient();
        await client.ConnectAsync();
        var requests = Enumerable.Range(0, 10)
            .Select(i => client.Management.GetQueueAsync(string.Create(CultureInfo.InvariantCulture, $"q{i}")))
            .ToArray();
        await Eventually.TrueAsync(() => broker.Connection.Messages.Count == 10, "all requests arrived");

        broker.Connection.Respond(0, "unknown", new BrokerResponse(200));
        foreach (var properties in broker.Connection.Messages.Reverse()
                     .Select(message => AmqpMessageView.Parse(message.Encoded).GetProperties()!))
        {
            broker.Connection.Respond(
                0,
                properties.MessageId,
                BrokerResponse.CreateQueueInfo(properties.To!["/queues/".Length..]));
        }

        (await Task.WhenAll(requests)).Select(info => info!.Name)
            .Should()
            .Equal(Enumerable.Range(0, 10).Select(i => string.Create(CultureInfo.InvariantCulture, $"q{i}")));
    }

    [Fact(Timeout = TestTimeout)]
    public async Task LateAnswerAfterATimeoutIsIgnoredAsync()
    {
        var time = new FakeTimeProvider();
        var isSilent = true;
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Answer = (
                _,
                _,
                _) => Volatile.Read(ref isSilent) ? null : new BrokerResponse(404, "none"),
        };
        await using var client = broker.CreateClient(timeProvider: time);
        await client.ConnectAsync();
        var request = client.Management.GetQueueAsync("slow");
        await Eventually.TrueAsync(() => broker.Connection.Messages.Count == 1, "the request arrived");

        time.Advance(TimeSpan.FromSeconds(21));

        await request.Awaiting(task => task).Should().ThrowAsync<TimeoutException>();
        var id = AmqpMessageView.Parse(broker.Connection.Messages.Single().Encoded).GetProperties()!.MessageId;
        broker.Connection.Respond(0, id, new BrokerResponse(500, "late"));
        Volatile.Write(ref isSilent, value: false);
        (await client.Management.GetQueueAsync("next")).Should().BeNull();
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task CallerCanStopWaitingAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Answer = static (
                _,
                _,
                _) => null,
        };
        await using var client = broker.CreateClient();
        await client.ConnectAsync();
        using var stop = new CancellationTokenSource();
        var request = client.Management.GetQueueAsync("slow", stop.Token);
        await Eventually.TrueAsync(() => broker.Connection.Messages.Count == 1, "the request arrived");

        await stop.CancelAsync();

        (await request.Awaiting(task => task).Should().ThrowAsync<OperationCanceledException>())
            .Which.CancellationToken.Should()
            .Be(stop.Token);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task LostConnectionFailsTheConnectionButTheClientAsksAgainAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Answer = static (
                    _,
                    path,
                    _) =>
                path.EndsWith("silent", StringComparison.Ordinal) ? null : new BrokerResponse(404, "none"),
        };
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var onConnection = connection.Management.GetQueueAsync("silent");
        await Eventually.TrueAsync(() => broker.Connection.Messages.Count == 1, "the request arrived");
        broker.Interceptor = (
            current,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Transfer
                || broker.Connections.Count > 1)
            {
                return false;
            }

            current.Transport.Broker.Close();
            return true;
        };

        var onClient = client.Management.GetQueueAsync("any");

        await onConnection.Awaiting(task => task).Should().ThrowAsync<ConnectionClosedException>();
        (await onClient).Should().BeNull();
        broker.Connections.Should().HaveCount(2);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task EndedSessionIsReplacedAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Answer = static (
                    _,
                    path,
                    _) =>
                path.EndsWith("silent", StringComparison.Ordinal) ? null : new BrokerResponse(404, "none"),
        };
        await using var client = broker.CreateClient();
        await client.ConnectAsync();
        var request = client.Management.GetQueueAsync("silent");
        await Eventually.TrueAsync(() => broker.Connection.Messages.Count == 1, "the request arrived");

        broker.Connection.RemoveSession(0);
        broker.Connection.Send(0, PerformativeCode.End, BrokerFrame.Error("amqp:internal-error", "crash"));

        (await request.Awaiting(task => task).Should().ThrowAsync<BrokerException>())
            .Which.Condition.Should()
            .Be("amqp:internal-error");
        (await client.Management.GetQueueAsync("next")).Should().BeNull();
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task QueueWithoutANameGetsAUniqueOneAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();

        var first = await client.Management.DeclareQueueAsync(new AmqpQueueDefinition());
        var second = await client.Management.DeclareQueueAsync(new AmqpQueueDefinition());

        first.Name.Should().StartWith("hare.gen-").And.NotBe(second.Name);
    }
}
