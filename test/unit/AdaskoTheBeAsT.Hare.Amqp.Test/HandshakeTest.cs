using System;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

public sealed class HandshakeTest
{
    private const int TestTimeout = 30_000;

    private static readonly HareEndpoint[] TwoEndpoints = [new("a", 1), new("b", 1)];

    [Fact(Timeout = TestTimeout)]
    public async Task OpensInTheRightOrderAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(options => options with
        {
            VirtualHost = "shop",
            ClientName = "orders",
            Heartbeat = TimeSpan.FromSeconds(10),
            MaxFrameSize = 4096,
        });

        var connection = await client.GetConnectionAsync();

        var frames = broker.Connection.Frames.ToArray();
        frames.Select(frame => frame.Code).Should().Equal(0, PerformativeCode.SaslInit, 0, PerformativeCode.Open);
        frames[0].Bytes.Should().Equal("AMQP\u0003\u0001\0\0"u8.ToArray());
        frames[1][0].AsString().Should().Be("PLAIN");
        Encoding.UTF8.GetString(frames[1][1].AsBinary().Span).Should().Be("\0guest\0guest");
        frames[2].Bytes.Should().Equal("AMQP\0\u0001\0\0"u8.ToArray());
        frames[3][0].AsString().Should().Be("orders");
        frames[3][1].AsString().Should().Be("vhost:shop");
        frames[3][2].AsInt64().Should().Be(4096);
        frames[3][4].AsInt64().Should().Be(10_000);
        frames[3][9].AsMap()["connection_name"].AsString().Should().Be("orders");
        connection.BrokerProperties!["product"].AsString().Should().Be("Fake");
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task TokenIsSentWithoutAUserNameAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(options => options with
        {
            Credentials = new TestCredentialsProvider(_ => new HareCredentials(string.Empty, "token")),
        });

        await client.ConnectAsync();

        var init = broker.Connection.GetFrames(PerformativeCode.SaslInit).Single();
        Encoding.UTF8.GetString(init[1].AsBinary().Span).Should().Be("\0\0token");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task WrongCredentialsAreFinalAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = AnswerSasl(1),
        };
        await using var client = broker.CreateClient(options => options with
        {
            Endpoints = TwoEndpoints,
        });

        var connect = () => client.ConnectAsync();

        await connect.Should().ThrowAsync<AuthenticationFailedException>();
        broker.Connections.Should().ContainSingle();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task UnknownMechanismIsFinalAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                connection,
                frame) =>
            {
                if (frame.Code != 0)
                {
                    return false;
                }

                connection.SendRaw(frame.Bytes);
                connection.Send(0, PerformativeCode.SaslMechanisms, Core.Messages.AmqpValue.FromSymbol("OTHER"));
                return true;
            },
        };
        await using var client = broker.CreateClient();

        var connect = () => client.ConnectAsync();

        await connect.Should().ThrowAsync<AuthenticationFailedException>();
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PermanentSaslErrorIsNotRepeatedButATemporaryOneIsAsync()
    {
        var broken = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = AnswerSasl(3),
        };
        await using var failing = broken.CreateClient();
        var connect = () => failing.ConnectAsync();
        (await connect.Should().ThrowAsync<BrokerException>()).Which.Code.Should().Be(3);

        var busy = new FakeBroker(TestContext.Current.CancellationToken);
        busy.Interceptor = (
            connection,
            frame) => busy.Connections.Count == 1 && AnswerSasl(4)(connection, frame);
        await using var client = busy.CreateClient();
        await client.ConnectAsync();
        busy.Connections.Should().HaveCount(2);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData("AMQP\0\0\u0009\u0001")]
    [InlineData("AMQP\0\u0001\0\0")]
    [InlineData("HTTP/1.1 400 Bad Request\r\n\r\n")]
    [InlineData("\0\0\0\u0004\u0002\0\0\0")]
    public async Task OtherProtocolIsRefusedAsync(string answer)
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                connection,
                _) =>
            {
                connection.SendRaw(Encoding.ASCII.GetBytes(answer));
                return true;
            },
        };
        await using var client = broker.CreateClient();

        var connect = () => client.ConnectAsync();

        await connect.Should().ThrowAsync<HareProtocolException>();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RefusedVirtualHostIsReportedWithItsConditionAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                connection,
                frame) =>
            {
                if (frame.Code != PerformativeCode.Open)
                {
                    return false;
                }

                connection.Send(0, PerformativeCode.Close, BrokerFrame.Error("amqp:not-allowed", "vhost is down"));
                return true;
            },
        };
        await using var client = broker.CreateClient();

        var connect = () => client.ConnectAsync();

        var error = (await connect.Should().ThrowAsync<BrokerException>()).Which;
        error.Condition.Should().Be("amqp:not-allowed");
        error.Message.Should().Contain("vhost is down");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SilentBrokerTimesOutAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                _,
                _) => true,
        };
        await using var client = broker.CreateClient(
            options => options with
            {
                ReconnectPolicy = new NoReconnectPolicy(),
            },
            time);
        var connecting = client.ConnectAsync();
        await Eventually.TrueAsync(() => broker.Connections.Any(c => !c.Frames.IsEmpty), "the client sent its header");

        time.Advance(TimeSpan.FromSeconds(31));

        await connecting.Awaiting(task => task).Should().ThrowAsync<TimeoutException>();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task NextEndpointIsTriedAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        broker.Interceptor = (
            connection,
            _) =>
        {
            if (!ReferenceEquals(connection, broker.Connections.First()))
            {
                return false;
            }

            connection.Transport.Broker.Close();
            return true;
        };
        await using var client = broker.CreateClient(options => options with
        {
            Endpoints = TwoEndpoints,
            ReconnectPolicy = new NoReconnectPolicy(),
        });

        await client.ConnectAsync();

        broker.Connections.Select(connection => connection.Transport.RemoteEndpoint.Host)
            .Order(StringComparer.Ordinal)
            .Should()
            .Equal("a", "b");
        broker.Transports.OpenCount.Should().Be(1);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(0)]
    [InlineData(0x41)]
    [InlineData(0x10)]
    public async Task ClosingWhileConnectingLeavesNothingOpenAsync(int silentCode)
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                _,
                frame) => frame.Code == (ulong)silentCode,
        };
        var client = broker.CreateClient();
        var connecting = client.ConnectAsync();
        var creating = client.CreatePublisherAsync(new AmqpPublisherOptions());
        await Eventually.TrueAsync(
            () => broker.Connections.Any(c => c.Frames.Any(frame => frame.Code == (ulong)silentCode)),
            "the client waits for an answer");

        await client.DisposeAsync();

        await connecting.Awaiting(task => task).Should().ThrowAsync<ObjectDisposedException>();
        await creating.Awaiting(task => task).Should().ThrowAsync<Exception>();
        broker.Transports.OpenCount.Should().Be(0);
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task CallerCanStopWaitingAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                _,
                _) => true,
        };
        await using var client = broker.CreateClient();
        using var stop = new System.Threading.CancellationTokenSource();
        var connecting = client.ConnectAsync(stop.Token);

        await stop.CancelAsync();

        await connecting.Awaiting(task => task).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task HeartbeatsAreSentTwiceInTheTimeThatTheBrokerAsksForAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            IdleTimeoutMilliseconds = 10_000u,
        };
        await using var client = broker.CreateClient(timeProvider: time);
        await client.ConnectAsync();

        for (var i = 1; i <= 3; i++)
        {
            time.Advance(TimeSpan.FromSeconds(5));
            var expected = i;
            await Eventually.TrueAsync(
                () => broker.Connection.Frames
                          .Where(frame => frame.Bytes.Length == 8 && frame.Bytes[0] == 0)
                          .Take(expected)
                          .Count()
                      >= expected,
                "a heartbeat arrived");
        }

        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SilentConnectionIsReplacedAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(
            options => options with
            {
                Heartbeat = TimeSpan.FromSeconds(10),
            },
            time);
        var connection = await client.GetConnectionAsync();

        for (var i = 0; i < 20; i++)
        {
            time.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(1);
        }

        await connection.Completion;
        connection.CloseReason.Should().BeOfType<HeartbeatTimeoutException>();
        await Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromMilliseconds(20));
                return broker.Connections.Count == 2;
            },
            "the client connected again");
    }

    private static Func<BrokerConnection, BrokerFrame, bool> AnswerSasl(byte code) =>
        (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.SaslInit)
            {
                return false;
            }

            connection.Send(0, PerformativeCode.SaslOutcome, code);
            return true;
        };
}
