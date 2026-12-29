using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Connections;

public sealed class ConnectionPoolTest
{
    private static readonly HareEndpoint Node = new("node0", 5552);

    [Fact(Timeout = Limits.Test)]
    public async Task ConnectionsAreSharedUntilTheyAreFullAsync()
    {
        var broker = new TestBroker();
        await using var pool = CreatePool(broker, entitiesPerConnection: 2);

        var leases = await Task.WhenAll(
            Enumerable.Range(0, 5).Select(_ => pool.AcquireAsync(Node, CancellationToken.None)));

        broker.Connections.Should().HaveCount(3);
        var sharing = leases.CountBy(lease => lease.Connection).Select(pair => pair.Value).Order();
        sharing.Should().Equal(1, 2, 2);
        leases.Should()
            .OnlyHaveUniqueItems(lease => new
            {
                lease.Connection,
                lease.Id,
            });
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AFullConnectionHas256DifferentIdsAsync()
    {
        var broker = new TestBroker();
        await using var pool = CreatePool(broker);
        var ids = new List<int>();

        for (var i = 0; i < 257; i++)
        {
            ids.Add((await pool.AcquireAsync(Node, CancellationToken.None)).Id);
        }

        ids.Should().Equal(Enumerable.Range(0, 256).Append(0));
        broker.Connections.Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnIdIsUsedAgainOnlyWhenItIsFreeAsync()
    {
        var broker = new TestBroker();
        await using var pool = CreatePool(broker);
        var first = await pool.AcquireAsync(Node, CancellationToken.None);
        var second = await pool.AcquireAsync(Node, CancellationToken.None);
        await pool.AcquireAsync(Node, CancellationToken.None);

        await first.ReleaseAsync(isIdFree: true);
        await second.ReleaseAsync(isIdFree: false);

        (await pool.AcquireAsync(Node, CancellationToken.None)).Id.Should().Be(first.Id);
        (await pool.AcquireAsync(Node, CancellationToken.None)).Id.Should().Be(3);
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheLastUserClosesTheConnectionAsync()
    {
        var broker = new TestBroker();
        await using var pool = CreatePool(broker);
        var first = await pool.AcquireAsync(Node, CancellationToken.None);
        var second = await pool.AcquireAsync(Node, CancellationToken.None);

        await first.ReleaseAsync(isIdFree: true);
        broker.Transports.OpenCount.Should().Be(1);
        await second.ReleaseAsync(isIdFree: true);

        broker.Transports.OpenCount.Should().Be(0);
        await pool.AcquireAsync(Node, CancellationToken.None);
        broker.Connections.Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ALostConnectionIsNotSharedAsync()
    {
        var broker = new TestBroker();
        await using var pool = CreatePool(broker);
        var lost = await pool.AcquireAsync(Node, CancellationToken.None);
        broker.Connections.Single().Drop();
        await lost.Connection.Completion;

        var next = await pool.AcquireAsync(Node, CancellationToken.None);

        next.Connection.Should().NotBeSameAs(lost.Connection);
        await lost.ReleaseAsync(isIdFree: true);
        broker.Transports.OpenCount.Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task EveryNodeHasItsOwnConnectionAsync()
    {
        var broker = new TestBroker();
        await using var pool = CreatePool(broker);

        await pool.AcquireAsync(Node, CancellationToken.None);
        await pool.AcquireAsync(new HareEndpoint("node1", 5552), CancellationToken.None);

        broker.Transports.Transports.Select(transport => transport.RemoteEndpoint.Host)
            .Should()
            .Equal("node0", "node1");
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCommandKey.PeerProperties)]
    [InlineData(StreamCommandKey.SaslAuthenticate)]
    [InlineData(StreamCommandKey.Open)]
    public async Task ClosingWhileAConnectionIsOpenedLeavesNothingAsync(ushort silentCommand)
    {
        var broker = new TestBroker
        {
            Intercept = (
                _,
                frame) => frame.Key == silentCommand,
        };
        var pool = CreatePool(broker);
        var acquiring = pool.AcquireAsync(Node, CancellationToken.None);
        await broker.WaitForAsync(silentCommand);

        await pool.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        await FluentActions.Awaiting(() => acquiring).Should().ThrowAsync<Exception>();
        var later = () => pool.AcquireAsync(Node, CancellationToken.None);
        await later.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheLastWaiterThatGivesUpClosesTheConnectionThatIsOpenedAsync()
    {
        using var stop = new CancellationTokenSource();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Open,
        };
        await using var pool = CreatePool(broker);
        var acquiring = pool.AcquireAsync(Node, stop.Token);
        await broker.WaitForAsync(StreamCommandKey.Open);

        await stop.CancelAsync();

        await FluentActions.Awaiting(() => acquiring).Should().ThrowAsync<OperationCanceledException>();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AFailedConnectionFailsEveryWaiterAndIsForgottenAsync()
    {
        var broker = new TestBroker();
        broker.Script.Codes[StreamCommandKey.Open] = 12;
        await using var pool = CreatePool(broker);

        var acquiring = Enumerable.Range(0, 3).Select(_ => pool.AcquireAsync(Node, CancellationToken.None)).ToArray();

        foreach (var attempt in acquiring)
        {
            await FluentActions.Awaiting(() => attempt).Should().ThrowAsync<BrokerException>();
        }

        broker.Transports.OpenCount.Should().Be(0);
        broker.Script.Codes.Clear();
        await pool.AcquireAsync(Node, CancellationToken.None);
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "one connection is open");
    }

    private static StreamConnectionPool CreatePool(
        TestBroker broker,
        int entitiesPerConnection = 256) =>
        new(TestConnections.CreateConnector(broker.CreateOptions()), entitiesPerConnection);
}
