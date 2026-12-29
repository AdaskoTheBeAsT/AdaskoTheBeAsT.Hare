using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Connections;

public sealed class CredentialRefreshTest
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(1000);

    [Fact(Timeout = Limits.Test)]
    public async Task ASecretIsReplacedBeforeItExpiresAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 0,
            },
        };
        await using var connection = await OpenAsync(broker, time);
        var peer = broker.Connections.Single();

        time.Advance(TimeSpan.FromSeconds(799));
        await Task.Delay(20);
        peer.Get(StreamCommandKey.SaslAuthenticate).Should().ContainSingle();
        await AdvanceUntilAsync(time, () => peer.Get(StreamCommandKey.SaslAuthenticate).Length == 2);

        var login = peer.Get(StreamCommandKey.SaslAuthenticate)[1].ReadRequest();
        login.Str().Should().Be("PLAIN");
        login.Bytes((int)login.U32()).Should().Equal("\0user\0token-2"u8.ToArray());
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ARefusedSecretIsTriedAgainAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 0,
            },
        };
        await using var connection = await OpenAsync(broker, time);
        var peer = broker.Connections.Single();
        broker.Script.Codes[StreamCommandKey.SaslAuthenticate] = 8;

        await AdvanceUntilAsync(time, () => peer.Get(StreamCommandKey.SaslAuthenticate).Length >= 3);

        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ABrokerThatCannotReplaceASecretIsNotAskedAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 0,
                Version = "3.12.0",
            },
        };
        await using var connection = await OpenAsync(broker, time);

        time.Advance(Lifetime * 2);
        await connection.DeleteAsync("s", TestContext.Current.CancellationToken);

        broker.Connections.Single().Get(StreamCommandKey.SaslAuthenticate).Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACloseStopsARefreshThatNobodyAnswersAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 0,
            },
        };
        var connection = await OpenAsync(broker, time);
        broker.Intercept = static (
            _,
            frame) => frame.Key == StreamCommandKey.SaslAuthenticate;
        await AdvanceUntilAsync(
            time,
            () => broker.Connections.Single().Get(StreamCommandKey.SaslAuthenticate).Length == 2);

        await connection.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
    }

    private static Task<Streams.Connections.StreamConnection> OpenAsync(
        TestBroker broker,
        FakeTimeProvider time) =>
        TestConnections.OpenAsync(
            broker,
            options => options with
            {
                Heartbeat = TimeSpan.Zero,
                Credentials = new ExpiringCredentialsProvider(time, Lifetime),
            },
            time);

    private static Task AdvanceUntilAsync(
        FakeTimeProvider time,
        Func<bool> condition) =>
        Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(10));
                return condition();
            },
            "the credentials are sent");
}
