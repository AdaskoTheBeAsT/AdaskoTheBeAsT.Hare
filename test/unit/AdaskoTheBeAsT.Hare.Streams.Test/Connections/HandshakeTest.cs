using System;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Connections;

public sealed class HandshakeTest
{
    private const ushort TuneAnswer = StreamCommandKey.Tune | StreamCommandKey.ResponseFlag;

    [Fact(Timeout = Limits.Test)]
    public async Task SendsTheCommandsInTheOrderOfTheProtocolAsync()
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                FrameMax = 500_000,
                HeartbeatSeconds = 0,
            },
        };
        await using var connection = await TestConnections.OpenAsync(
            broker,
            options => options with
            {
                VirtualHost = "orders",
                ClientName = "test",
                Heartbeat = TimeSpan.FromSeconds(7),
            });
        var peer = broker.Connections.Single();
        ushort[] expected =
        [
            StreamCommandKey.PeerProperties,
            StreamCommandKey.SaslHandshake,
            StreamCommandKey.SaslAuthenticate,
            TuneAnswer,
            StreamCommandKey.Open,
            StreamCommandKey.ExchangeCommandVersions,
        ];

        peer.Frames.Select(frame => frame.Key).Should().Equal(expected);
        var properties = peer.Get(StreamCommandKey.PeerProperties).Single().ReadRequest();
        properties.U32().Should().Be(4);
        Encoding.UTF8.GetString(peer.Get(StreamCommandKey.PeerProperties).Single().Body)
            .Should()
            .Contain("AdaskoTheBeAsT.Hare.Streams")
            .And.Contain("connection_name");
        var login = peer.Get(StreamCommandKey.SaslAuthenticate).Single().ReadRequest();
        login.Str().Should().Be("PLAIN");
        login.Bytes((int)login.U32()).Should().Equal("\0guest\0guest"u8.ToArray());
        var tune = peer.Get(TuneAnswer).Single().Read();
        tune.U32().Should().Be(500_000);
        tune.U32().Should().Be(7);
        peer.Get(StreamCommandKey.Open).Single().ReadRequest().Str().Should().Be("orders");
        connection.MaxFrameSize.Should().Be(500_000);
        connection.Capabilities.BrokerVersion.Should().Be("4.4.2");
        connection.Capabilities.SupportsFiltering.Should().BeTrue();
        connection.Capabilities.SupportsOffsetResolution.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnOldBrokerIsNotAskedForItsCommandsAsync()
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                Version = "3.10.25",
            },
        };

        await using var connection = await TestConnections.OpenAsync(broker);

        broker.Connections.Single().Get(StreamCommandKey.ExchangeCommandVersions).Should().BeEmpty();
        connection.Capabilities.SupportsFiltering.Should().BeFalse();
        connection.Capabilities.SupportsOffsetResolution.Should().BeFalse();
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
    public async Task WrongCredentialsFailAtOnceAsync()
    {
        var broker = new TestBroker();
        broker.Script.Codes[StreamCommandKey.SaslAuthenticate] = 8;
        await using var client = broker.CreateClient();

        var connecting = () => client.ConnectAsync();

        await connecting.Should().ThrowAsync<AuthenticationFailedException>();
        broker.Connections.Should().ContainSingle();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ARefusedVirtualHostFailsAtOnceAsync()
    {
        var broker = new TestBroker();
        broker.Script.Codes[StreamCommandKey.Open] = 12;
        await using var client = broker.CreateClient();

        var connecting = () => client.ConnectAsync();

        (await connecting.Should().ThrowAsync<BrokerException>()).Which.Code.Should().Be(12);
        broker.Connections.Should().ContainSingle();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AMechanismThatNobodyKnowsFailsAtOnceAsync()
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                Mechanisms = ["EXTERNAL"],
            },
        };
        await using var client = broker.CreateClient();

        var connecting = () => client.ConnectAsync();

        await connecting.Should().ThrowAsync<AuthenticationFailedException>();
        broker.Connections.Should().ContainSingle();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCommandKey.PeerProperties)]
    [InlineData(StreamCommandKey.SaslHandshake)]
    [InlineData(StreamCommandKey.SaslAuthenticate)]
    [InlineData(StreamCommandKey.Open)]
    [InlineData(StreamCommandKey.ExchangeCommandVersions)]
    public async Task ALostConnectionEndsTheHandshakeAsync(ushort key)
    {
        var broker = new TestBroker
        {
            Intercept = (
                peer,
                frame) => DropAt(peer, frame, key),
        };

        var connecting = () => TestConnections.OpenAsync(broker);

        await connecting.Should().ThrowAsync<ConnectionClosedException>();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCommandKey.PeerProperties)]
    [InlineData(StreamCommandKey.SaslAuthenticate)]
    [InlineData(StreamCommandKey.Open)]
    public async Task ASilentBrokerEndsInATimeoutAsync(ushort key)
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Intercept = (
                _,
                frame) => frame.Key == key,
        };
        var connecting = TestConnections.OpenAsync(
            broker,
            options => options with
            {
                ConnectTimeout = TimeSpan.FromSeconds(5),
            },
            time);
        await broker.WaitForAsync(key);
        connecting.IsCompleted.Should().BeFalse();

        time.Advance(TimeSpan.FromSeconds(5));

        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<TimeoutException>();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheCallerCanStopTheHandshakeAsync()
    {
        using var stop = new CancellationTokenSource();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.SaslHandshake,
        };
        var connecting = TestConnections.CreateConnector(broker.CreateOptions()).ConnectAnyAsync(stop.Token);
        await broker.WaitForAsync(StreamCommandKey.SaslHandshake);

        await stop.CancelAsync();

        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<OperationCanceledException>();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheNextEndpointIsTriedAsync()
    {
        for (var i = 0; i < 10; i++)
        {
            var broker = new TestBroker
            {
                Intercept = DropBadHost,
            };
            await using var connection = await TestConnections.OpenAsync(
                broker,
                static options => options with
                {
                    Endpoints = [new HareEndpoint("bad", 1), new HareEndpoint("good", 1)],
                });

            connection.RemoteEndpoint.Host.Should().Be("good");
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheErrorNamesEveryBrokerThatCannotBeReachedAsync()
    {
        var broker = new TestBroker
        {
            Intercept = DropBadHost,
        };

        var connecting = () => TestConnections.OpenAsync(
            broker,
            static options => options with
            {
                Endpoints = [new HareEndpoint("bad", 1), new HareEndpoint("bad", 2)],
            });

        var error = (await connecting.Should().ThrowAsync<ConnectionClosedException>().WithMessage("*bad:1*")).Which;
        error.Message.Should().Contain("bad:2");
        error.InnerException.Should()
            .BeOfType<AggregateException>()
            .Which.InnerExceptions.Should()
            .HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AChunkIsLimitedToAFrameUntilTheBrokerIsKnownAsync()
    {
        var broker = new TestBroker
        {
            Intercept = static (
                peer,
                frame) =>
            {
                if (frame.Key == StreamCommandKey.PeerProperties)
                {
                    peer.Send(Hex.Parse("00100001 0008 0001"));
                    return true;
                }

                return false;
            },
        };

        var connecting = () => TestConnections.OpenAsync(broker);

        (await connecting.Should().ThrowAsync<ConnectionClosedException>())
            .Which.InnerException.Should()
            .BeOfType<HareProtocolException>();
    }

    private static bool DropBadHost(
        BrokerConnection peer,
        ClientFrame frame) =>
        string.Equals(peer.Transport.RemoteEndpoint.Host, "bad", StringComparison.Ordinal)
        && DropAt(peer, frame, frame.Key);

    private static bool DropAt(
        BrokerConnection peer,
        ClientFrame frame,
        ushort key)
    {
        if (frame.Key != key)
        {
            return false;
        }

        peer.Drop();
        return true;
    }
}
