using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Resilience;

public sealed class ConnectionSupervisorTest
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task SharesOneConnectionAndReplacesALostOneAsync()
    {
        var connections = new ConcurrentQueue<FakeConnection>();
        await using var supervisor = Create(_ =>
        {
            var connection = new FakeConnection();
            connections.Enqueue(connection);
            return Task.FromResult(connection);
        });

        var all = await Task.WhenAll(
                Enumerable.Range(0, 20)
                    .Select(_ => supervisor.GetAsync(CancellationToken.None).AsTask()))
            .WaitAsync(Timeout);
        all.Distinct().Should().ContainSingle();

        all[0].Lose();
        var next = await supervisor.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout);

        next.Should().NotBeSameAs(all[0]);
        all[0].Disposals.Should().Be(1);
        connections.Should().HaveCount(2);
    }

    [Fact]
    public async Task RetriesTemporaryErrorsAsync()
    {
        var attempts = 0;
        await using var supervisor = Create(_ => Interlocked.Increment(ref attempts) < 4
            ? Task.FromException<FakeConnection>(new ConnectionClosedException("refused"))
            : Task.FromResult(new FakeConnection()));

        await supervisor.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout);

        attempts.Should().Be(4);
    }

    [Fact]
    public async Task ConnectionsThatWorkedDoNotMakeTheWaitingLongerAndLongerAsync()
    {
        var policy = new RecordingReconnectPolicy();
        await using var supervisor = new ConnectionSupervisor<FakeConnection>(
            static _ => Task.FromResult(new FakeConnection()),
            policy,
            TimeProvider.System,
            NullLogger.Instance);

        for (var i = 0; i < 8; i++)
        {
            var connection = await supervisor.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout);
            connection.Lose();
        }

        await supervisor.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout);
        policy.Attempts.Should().Equal(1, 2, 3, 3, 3, 3, 3, 3);
    }

    [Fact]
    public async Task FailedAttemptsMakeTheWaitingLongerAsync()
    {
        var policy = new RecordingReconnectPolicy();
        var attempts = 0;
        await using var supervisor = new ConnectionSupervisor<FakeConnection>(
            _ => Interlocked.Increment(ref attempts) <= 6
                ? Task.FromException<FakeConnection>(new ConnectionClosedException("refused"))
                : Task.FromResult(new FakeConnection()),
            policy,
            TimeProvider.System,
            NullLogger.Instance);

        await supervisor.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout);

        policy.Attempts.Should().Equal(1, 2, 3, 4, 5, 6);
    }

    [Fact]
    public async Task ReportsPermanentErrorsAndStartsOverOnTheNextCallAsync()
    {
        var attempts = 0;
        await using var supervisor = Create(_ => Interlocked.Increment(ref attempts) == 1
            ? Task.FromException<FakeConnection>(new AuthenticationFailedException("wrong password"))
            : Task.FromResult(new FakeConnection()));

        await supervisor.Invoking(s => s.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout))
            .Should()
            .ThrowAsync<AuthenticationFailedException>();
        attempts.Should().Be(1);

        await supervisor.GetAsync(CancellationToken.None).AsTask().WaitAsync(Timeout);
        attempts.Should().Be(2);
    }

    [Fact]
    public async Task CallerCancellationDoesNotStopTheAttemptAsync()
    {
        var connect = new TaskCompletionSource<FakeConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var supervisor = Create(_ => connect.Task);
        using var source = new CancellationTokenSource();
        var canceled = supervisor.GetAsync(source.Token).AsTask();
        var waiting = supervisor.GetAsync(CancellationToken.None).AsTask();

        await source.CancelAsync();
        await canceled.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
        var connection = new FakeConnection();
        connect.SetResult(connection);

        (await waiting.WaitAsync(Timeout)).Should().BeSameAs(connection);
    }

    [Fact]
    public async Task DisposeClosesTheConnectionAndFailsWaitersAsync()
    {
        var connection = new FakeConnection();
        var supervisor = Create(_ => Task.FromResult(connection));
        await supervisor.GetAsync(CancellationToken.None);

        await Task.WhenAll(supervisor.DisposeAsync().AsTask(), supervisor.DisposeAsync().AsTask()).WaitAsync(Timeout);

        connection.Disposals.Should().Be(1);
        await supervisor.Invoking(async s => await s.GetAsync(CancellationToken.None))
            .Should()
            .ThrowAsync<ObjectDisposedException>();

        var stuck = Create(token => Task.Delay(System.Threading.Timeout.Infinite, token)
            .ContinueWith(_ => new FakeConnection(), token, TaskContinuationOptions.None, TaskScheduler.Default));
        var waiter = stuck.GetAsync(CancellationToken.None).AsTask();
        await stuck.DisposeAsync().AsTask().WaitAsync(Timeout);
        await waiter.Invoking(t => t).Should().ThrowAsync<ObjectDisposedException>();
    }

    private static ConnectionSupervisor<FakeConnection> Create(Func<CancellationToken, Task<FakeConnection>> connect) =>
        new(
            connect,
            new ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(5),
                int.MaxValue),
            TimeProvider.System,
            NullLogger.Instance);
}
