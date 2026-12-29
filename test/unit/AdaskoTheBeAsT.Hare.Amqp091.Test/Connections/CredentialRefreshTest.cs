using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Connections;

public sealed class CredentialRefreshTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task SendsANewSecretBeforeTheOldOneExpiresAsync()
    {
        var time = new FakeTimeProvider();
        var provider = new ExpiringCredentialsProvider(time, TimeSpan.FromSeconds(100));
        var broker = new TestBroker();
        await using var client = broker.CreateClient(
            o => o with
            {
                Credentials = provider,
            },
            timeProvider: time);
        await client.ConnectAsync();

        time.Advance(TimeSpan.FromSeconds(75));
        broker.Connection.Sent(MethodIds.ConnectionUpdateSecret).Should().BeEmpty();
        time.Advance(TimeSpan.FromSeconds(6));
        await broker.Connection.WaitForAsync(MethodIds.ConnectionUpdateSecret);
        await Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(2));
                return broker.Connection.Sent(MethodIds.ConnectionUpdateSecret).Length >= 3;
            },
            "the renewed secrets were renewed too");

        broker.Connection.Sent(MethodIds.ConnectionUpdateSecret)
            .Take(3)
            .Select(frame => frame.Arguments.ReadLongString())
            .Should()
            .Equal("token-2", "token-3", "token-4");

        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TriesAgainWhenTheProviderFailsAsync()
    {
        var time = new FakeTimeProvider();
        var provider = new ExpiringCredentialsProvider(time, TimeSpan.FromSeconds(100))
        {
            FailingCalls = 2,
        };
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(
            o => o with
            {
                Credentials = provider,
            },
            log,
            time);
        await client.ConnectAsync();

        await Eventually.TrueAsync(
            () =>
            {
                time.Advance(TimeSpan.FromSeconds(2));
                return broker.Connection.Sent(MethodIds.ConnectionUpdateSecret).Length > 0;
            },
            "the secret was renewed");

        log.Texts(111).Should().HaveCount(2);
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsWhenTheBrokerRefusesTheSecretAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        await connection.UpdateSecretAsync("fine");
        broker.On(
            MethodIds.ConnectionUpdateSecret,
            (
                c,
                _) => c.Send(Wire.Close(0, 530, "NOT_ALLOWED - bad token", MethodIds.ConnectionUpdateSecret)));

        await connection.Invoking(c => c.UpdateSecretAsync("bad"))
            .Should()
            .ThrowAsync<Amqp091BrokerException>()
            .WithMessage("*bad token*");
        await connection.Invoking(c => c.UpdateSecretAsync("late")).Should().ThrowAsync<HareException>();
        broker.Connection.Sent(MethodIds.ConnectionUpdateSecret)[0]
            .Arguments.ReadLongString()
            .Should()
            .Be("fine");
    }
}
