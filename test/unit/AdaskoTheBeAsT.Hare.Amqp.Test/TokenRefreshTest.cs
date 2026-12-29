using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

public sealed class TokenRefreshTest
{
    private const int TestTimeout = 30_000;
    private const int RefreshFailedEvent = 111;
    private const int RefreshedEvent = 110;

    [Fact(Timeout = TestTimeout)]
    public async Task NewTokenIsSentBeforeTheOldOneExpiresAsync()
    {
        var time = new FakeTimeProvider();
        var start = time.GetUtcNow();
        var tokens = new ConcurrentQueue<string>();
        var broker = CreateBroker(tokens, failures: 0, TestContext.Current.CancellationToken);
        var credentials = new TestCredentialsProvider(number => new HareCredentials(
            string.Empty,
            number == 1 ? "first" : "second",
            start.AddSeconds(100 * number)));
        await using var client = broker.CreateClient(
            options => options with
            {
                Credentials = credentials,
            },
            time);
        await client.ConnectAsync();

        await AdvanceUntilRequestAsync(time, credentials, count: 2);
        await Eventually.TrueAsync(() => tokens.Count == 1, "the broker gets the token");
        (time.GetUtcNow() - start).Should().BeGreaterThanOrEqualTo(TimeSpan.FromSeconds(80));
        var afterFirst = time.GetUtcNow();
        await AdvanceUntilRequestAsync(time, credentials, count: 3);
        (time.GetUtcNow() - afterFirst).Should()
            .BeGreaterThan(TimeSpan.FromSeconds(80), "the second token lives longer");
        await Eventually.TrueAsync(() => tokens.Count == 2, "the broker gets the next token");

        tokens.Should().Equal("second", "second");
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task FailedRefreshIsRepeatedAsync()
    {
        var time = new FakeTimeProvider();
        var start = time.GetUtcNow();
        var logger = new RecordingLogger();
        var tokens = new ConcurrentQueue<string>();
        var broker = CreateBroker(tokens, failures: 1, TestContext.Current.CancellationToken);
        var credentials = new TestCredentialsProvider(number => number switch
        {
            1 => new HareCredentials(string.Empty, "first", start.AddSeconds(100)),
            2 => throw new InvalidOperationException("The token server is down."),
            _ => new HareCredentials(string.Empty, "later", start.AddDays(1)),
        });
        await using var client = broker.CreateClient(
            options => options with
            {
                Credentials = credentials,
            },
            time,
            logger);
        await client.ConnectAsync();

        await AdvanceUntilRequestAsync(time, credentials, count: 2);
        await WaitForEventsAsync(logger, RefreshFailedEvent, count: 1);
        await AdvanceUntilRequestAsync(time, credentials, count: 3);
        await WaitForEventsAsync(logger, RefreshFailedEvent, count: 2);
        await AdvanceUntilRequestAsync(time, credentials, count: 4);
        await WaitForEventsAsync(logger, RefreshedEvent, count: 1);

        (time.GetUtcNow() - start).Should().BeLessThan(TimeSpan.FromSeconds(100), "the old token must not expire");
        tokens.Should().Equal("later", "later");
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PasswordThatDoesNotExpireIsNotSentAgainAsync()
    {
        var time = new FakeTimeProvider();
        var tokens = new ConcurrentQueue<string>();
        var broker = CreateBroker(tokens, failures: 0, TestContext.Current.CancellationToken);
        var credentials = new TestCredentialsProvider(_ => new HareCredentials("guest", "guest"));
        await using var client = broker.CreateClient(
            options => options with
            {
                Credentials = credentials,
            },
            time);
        await client.ConnectAsync();

        for (var i = 0; i < 10; i++)
        {
            time.Advance(TimeSpan.FromDays(1));
            await client.Management.DeleteQueueAsync("barrier");
        }

        credentials.Count.Should().Be(1);
        tokens.Should().BeEmpty();
    }

    private static FakeBroker CreateBroker(
        ConcurrentQueue<string> tokens,
        int failures,
        CancellationToken cancellationToken) =>
        new(cancellationToken)
        {
            Answer = (
                method,
                path,
                body) =>
            {
                if (!string.Equals(path, "/auth/tokens", StringComparison.Ordinal))
                {
                    return new BrokerResponse(
                        200,
                        new AmqpMap
                        {
                            ["message_count"] = 0UL,
                        });
                }

                method.Should().Be("PUT");
                tokens.Enqueue(Encoding.UTF8.GetString(body.AsBinary().Span));
                return new BrokerResponse(tokens.Count > failures ? 204 : 400, "refused");
            },
        };

    /// <summary>
    /// Moves the time in small steps, because the client starts its timers in the background, until the client asks
    /// for credentials.
    /// </summary>
    private static Task AdvanceUntilRequestAsync(
        FakeTimeProvider time,
        TestCredentialsProvider credentials,
        int count) =>
        Eventually.TrueAsync(
            () =>
            {
                if (credentials.Count >= count)
                {
                    return true;
                }

                time.Advance(TimeSpan.FromSeconds(1));
                return false;
            },
            "the client asks for credentials");

    private static Task WaitForEventsAsync(
        RecordingLogger logger,
        int number,
        int count) =>
        Eventually.TrueAsync(
            () => logger.Events.Where(value => value == number).Take(count + 1).Count() == count,
            "the event is logged");
}
