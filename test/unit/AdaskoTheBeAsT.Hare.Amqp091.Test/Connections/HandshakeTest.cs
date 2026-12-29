using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Connections;

public sealed class HandshakeTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task ConnectsWithTheConfiguredValuesAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.ConnectionStartOk,
            (
                c,
                _) => c.Send(TestBroker.Tune(100, 8192, 30)));
        await using var client = broker.CreateClient(options => options with
        {
            VirtualHost = "sales",
            ClientName = "orders",
            Credentials = new StaticCredentialsProvider("user", "secret"),
            Heartbeat = TimeSpan.FromSeconds(60),
        });

        var connection = await client.GetConnectionAsync();

        connection.IsOpen.Should().BeTrue();
        connection.MaxFrameSize.Should().Be(8192);
        connection.ServerProperties["product"].AsString().Should().Be(nameof(TestBroker));
        broker.Connection.Greeting.Should().Equal([.. "AMQP"u8, 0, 0, 9, 1]);
        AssertStartOk(broker.Connection.Sent(MethodIds.ConnectionStartOk).Single());
        broker.Connection.Sent(MethodIds.ConnectionTuneOk)
            .Single()
            .Payload[4..]
            .Should()
            .Equal(0, 100, 0, 0, 32, 0, 0, 30);
        broker.Connection.Sent(MethodIds.ConnectionOpen).Single().Arguments.ReadShortString().Should().Be("sales");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AProviderThatHangsDoesNotBlockTheCloseAsync()
    {
        var provider = new HangingCredentialsProvider();
        var broker = new TestBroker();
        var client = broker.CreateClient(options => options with
        {
            Credentials = provider,
        });
        var connecting = client.ConnectAsync();
        await provider.Asked;

        await client.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsTheVersionThatTheBrokerWantsAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = c => c.Send([.. "AMQP"u8, 0, 1, 0, 0]),
        };
        await using var client = broker.CreateClient();

        await client.Invoking(c => c.ConnectAsync())
            .Should()
            .ThrowAsync<HareProtocolException>()
            .WithMessage("*version*");
        await AssertGaveUpAsync(broker);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RefusesAnotherProtocolVersionInTheGreetingAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = c => c.Send(TestBroker.Start(minorVersion: 8)),
        };
        await using var client = broker.CreateClient();

        await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<HareProtocolException>().WithMessage("*0-8*");
        await AssertGaveUpAsync(broker);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsWrongCredentialsWithoutRetriesAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.ConnectionStartOk,
            (
                c,
                _) => c.Send(Wire.Close(0, 403, "ACCESS_REFUSED - Login was refused")));
        await using var client = broker.CreateClient();

        var error = await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<AuthenticationFailedException>();

        error.Which.InnerException.Should().BeOfType<Amqp091BrokerException>().Which.Code.Should().Be(403);
        await AssertGaveUpAsync(broker);
        broker.Connection.Frames.Last().Method.Should().Be(MethodIds.ConnectionCloseOk);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnswersTheCloseOfTheBrokerBeforeItGivesUpAsync()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new TestBroker();
        broker.On(
            MethodIds.ConnectionStartOk,
            (
                c,
                _) =>
            {
                c.Transport.BlockWritesUntil(release.Task);
                c.Send(Wire.Close(0, 403, "ACCESS_REFUSED - Login was refused"));
            });
        await using var client = broker.CreateClient();

        var connecting = client.ConnectAsync();
        await connecting.WaitAsync(TimeSpan.FromMilliseconds(200))
            .ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext | ConfigureAwaitOptions.SuppressThrowing);

        connecting.IsCompleted.Should().BeFalse();
        release.SetResult();
        await connecting.Awaiting(static task => task).Should().ThrowAsync<AuthenticationFailedException>();
        await AssertGaveUpAsync(broker);
        broker.Connection.Frames.Last().Method.Should().Be(MethodIds.ConnectionCloseOk);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ExplainsASocketThatClosesAfterTheCredentialsAsync(bool reportsFailedLogin)
    {
        var broker = new TestBroker
        {
            OnGreeting = c => c.Send(TestBroker.Start(reportsFailedLogin: reportsFailedLogin)),
        };
        broker.On(
            MethodIds.ConnectionStartOk,
            (
                c,
                _) => c.Drop());
        await using var client = broker.CreateClient(options => options with
        {
            ReconnectPolicy = new NoRetryPolicy(),
        });

        var error = await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<HareException>();

        error.Which.Should()
            .BeOfType(
                reportsFailedLogin ? typeof(ConnectionClosedException) : typeof(AuthenticationFailedException));
        await AssertGaveUpAsync(broker);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RefusesMechanismsThatItCannotDoAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = c => c.Send(TestBroker.Start("GSSAPI")),
        };
        await using var client = broker.CreateClient();

        await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<AuthenticationFailedException>();
        await AssertGaveUpAsync(broker);
        broker.Connection.Frames.Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RefusesASecondAuthenticationStepAsync()
    {
        var broker = new TestBroker();
        broker.Answer(MethodIds.ConnectionStartOk, MethodIds.ConnectionSecure, w => w.WriteLongString("challenge"));
        await using var client = broker.CreateClient();

        await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<AuthenticationFailedException>();
        await AssertGaveUpAsync(broker);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsAMissingVirtualHostWithoutRetriesAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.ConnectionOpen,
            (
                c,
                _) => c.Send(Wire.Close(0, 530, "NOT_ALLOWED - vhost x not found", MethodIds.ConnectionOpen)));
        await using var client = broker.CreateClient();

        var error = await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<Amqp091BrokerException>();

        error.Which.Code.Should().Be(530);
        error.Which.Condition.Should().Be("NOT_ALLOWED");
        error.Which.IsTransient.Should().BeFalse();
        (error.Which.ClassId, error.Which.MethodId).Should().Be((10, 40));
        await AssertGaveUpAsync(broker);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(0u)]
    [InlineData(MethodIds.ConnectionStartOk)]
    [InlineData(MethodIds.ConnectionOpen)]
    public async Task LimitsTheTimeOfTheWholeHandshakeAsync(uint silentAfter)
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        if (silentAfter == 0)
        {
            broker.OnGreeting = static _ => { };
        }
        else
        {
            broker.Ignore(silentAfter);
        }

        await using var client = broker.CreateClient(
            options => options with
            {
                ConnectTimeout = TimeSpan.FromSeconds(5),
                ReconnectPolicy = new NoRetryPolicy(),
            },
            timeProvider: time);
        var connecting = client.ConnectAsync();
        var connection = await broker.WaitForConnectionAsync(1);
        await Eventually.TrueAsync(() => connection.Greeting.Length == 8, "the client sent the protocol header");
        if (silentAfter != 0)
        {
            await connection.WaitForAsync(silentAfter);
        }

        time.Advance(TimeSpan.FromSeconds(4));
        connecting.IsCompleted.Should().BeFalse();
        time.Advance(TimeSpan.FromSeconds(2));

        await connecting.Invoking(t => t).Should().ThrowAsync<TimeoutException>();
        await AssertGaveUpAsync(broker);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CallerCanStopWaitingAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = static _ => { },
        };
        await using var client = broker.CreateClient();
        using var source = new CancellationTokenSource();
        var connecting = client.ConnectAsync(source.Token);
        await broker.WaitForConnectionAsync(1);

        await source.CancelAsync();

        await connecting.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData("01 0000 FFFFFFFF")]
    [InlineData("01 0000 00000004 000A000A 00")]
    [InlineData("01 0000 00000004 000A000A CE")]
    [InlineData("01 0000 00000002 000A CE")]
    [InlineData("01 0000 00000004 000A001E CE")]
    [InlineData("01 0001 00000004 000A000A CE")]
    [InlineData("03 0000 00000004 000A000A CE")]
    [InlineData("485454502F312E31203430302042616420")]
    public async Task ReportsMalformedAnswersAsync(string hex)
    {
        var answer = Convert.FromHexString(hex.Replace(" ", string.Empty, StringComparison.Ordinal));
        var broker = new TestBroker
        {
            OnGreeting = c => c.Send(answer),
        };
        await using var client = broker.CreateClient();

        await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<HareProtocolException>();
        await AssertGaveUpAsync(broker);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RandomAnswersEndTheAttemptAsync()
    {
        var random = new Random(99);
        for (var i = 0; i < 200; i++)
        {
            var broker = new TestBroker
            {
                OnGreeting = c =>
                {
                    var answer = TestBroker.Start();
                    for (var n = 0; n < 5; n++)
                    {
                        answer[random.Next(answer.Length)] = (byte)random.Next(256);
                    }

                    c.Send(answer);
                    c.Drop();
                },
            };
            await using var client = broker.CreateClient(o => o with
            {
                ReconnectPolicy = new NoRetryPolicy(),
            });

            await client.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<HareException>();
            await AssertGaveUpAsync(broker);
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TriesTheNextEndpointButNotAfterAFailedLoginAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = c =>
            {
                if (string.Equals(c.Transport.RemoteEndpoint.Host, "good", StringComparison.Ordinal))
                {
                    c.Send(TestBroker.Start());
                }
                else
                {
                    c.Drop();
                }
            },
        };
        HareEndpoint[] endpoints = [new("bad", 1), new("good", 1), new("worse", 1)];
        for (var i = 0; i < 10; i++)
        {
            await using var client = broker.CreateClient(options => options with
            {
                Endpoints = endpoints,
                ReconnectPolicy = new NoRetryPolicy(),
            });
            (await client.GetConnectionAsync()).Endpoint.Host.Should().Be("good");
        }

        var before = broker.Connections.Count;
        broker.OnGreeting = c => c.Send(TestBroker.Start());
        broker.On(
            MethodIds.ConnectionStartOk,
            (
                c,
                _) => c.Send(Wire.Close(0, 403, "ACCESS_REFUSED")));
        await using var refused = broker.CreateClient(options => options with
        {
            Endpoints = endpoints,
        });
        await refused.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<AuthenticationFailedException>();
        broker.Connections.Should().HaveCount(before + 1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TranslatesTransportErrorsAsync()
    {
        await using var client = new Amqp091Client(
            new TestBroker().CreateOptions() with
            {
                TransportFactory = new FailingTransportFactory(new IOException("no route")),
                ReconnectPolicy = new NoRetryPolicy(),
            });
        await client.Invoking(c => c.ConnectAsync())
            .Should()
            .ThrowAsync<ConnectionClosedException>()
            .WithMessage("*no route*");

        await using var secure = new Amqp091Client(
            new TestBroker().CreateOptions() with
            {
                TransportFactory = new FailingTransportFactory(
                    new System.Security.Authentication.AuthenticationException("bad certificate")),
            });
        await secure.Invoking(c => c.ConnectAsync()).Should().ThrowAsync<AuthenticationFailedException>();
    }

    private static void AssertStartOk(BrokerFrame frame)
    {
        var arguments = frame.Arguments;
        FieldTableReader.ReadTable(ref arguments)["connection_name"].AsString().Should().Be("orders");
        arguments.ReadShortString().Should().Be("PLAIN");
        arguments.ReadLongString().Should().Be("\0user\0secret");
        arguments.ReadShortString().Should().Be("en_US");
    }

    private static async Task AssertGaveUpAsync(TestBroker broker)
    {
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 0, "the connection was closed");
        await broker.Transports.BrokerCompletion;
        broker.Connections.Should().ContainSingle();
    }
}
