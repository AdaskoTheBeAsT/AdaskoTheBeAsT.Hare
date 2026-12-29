using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test;

public sealed class TopologyTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task EverySettingIsSentAsAnArgumentAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();

        await client.Topology.CreateStreamAsync(
            new StreamDefinition("s")
            {
                MaxLengthBytes = 1000,
                MaxAge = TimeSpan.FromMinutes(1.5),
                MaxSegmentSizeBytes = 500,
                InitialClusterSize = 3,
                LeaderLocator = StreamLeaderLocator.Balanced,
                FilterSizeBytes = 32,
                Arguments = new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["x-own"] = "1",
                },
            });

        var request = broker.Connections.Single().Get(StreamCommandKey.Create).Single().ReadRequest();
        request.Str().Should().Be("s");
        var arguments = Enumerable.Range(0, (int)request.U32())
            .ToDictionary(_ => request.Str(), _ => request.Str(), StringComparer.Ordinal);
        arguments.Should()
            .BeEquivalentTo(
                new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["x-own"] = "1",
                    ["max-length-bytes"] = "1000",
                    ["max-age"] = "90s",
                    ["stream-max-segment-size-bytes"] = "500",
                    ["initial-cluster-size"] = "3",
                    ["queue-leader-locator"] = "balanced",
                    ["stream-filter-size-bytes"] = "32",
                });
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CreatingTheSameAgainIsASuccessAndADifferenceIsAnErrorAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var definition = new StreamDefinition("s");

        broker.Script.Codes[StreamCommandKey.Create] = 5;
        await client.Topology.CreateStreamAsync(definition);
        broker.Script.Codes[StreamCommandKey.Create] = 17;

        (await FluentActions.Awaiting(() => client.Topology.CreateStreamAsync(definition))
                .Should()
                .ThrowAsync<BrokerException>()).Which.Code.Should()
            .Be(17);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task QuestionsAboutStreamsAreAnsweredAsync()
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                Partitions = ["s-0"],
                Route = ["s-1"],
            },
        };
        broker.Script.MissingStreams["missing"] = true;
        await using var client = broker.CreateClient();

        (await client.Topology.StreamExistsAsync("s")).Should().BeTrue();
        (await client.Topology.StreamExistsAsync("missing")).Should().BeFalse();
        (await client.Topology.GetPartitionsAsync("s")).Should().Equal("s-0");
        (await client.Topology.GetRouteAsync("s", "key")).Should().Equal("s-1");
        var statistics = await client.Topology.GetStatisticsAsync("s");
        statistics.FirstOffset.Should().Be(7);
        statistics.CommittedChunkOffset.Should().BeNull();
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OffsetsAreStoredAndReadAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();

        (await client.Offsets.QueryOffsetAsync("c", "s")).Should().BeNull();
        await client.Offsets.StoreOffsetAsync("c", "s", 12);

        (await client.Offsets.QueryOffsetAsync("c", "s")).Should().Be(12);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheTopologyIsDeclaredOnEveryNewConnectionBeforeItIsUsedAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient(static options => options with
        {
            Topology = static async (
                    topology,
                    cancellationToken) =>
                await topology.CreateStreamAsync(new StreamDefinition("s"), cancellationToken),
        });
        await client.ConnectAsync();
        broker.Connections.Single().Drop();
        await broker.WaitForConnectionAsync(1);

        await client.Topology.StreamExistsAsync("s");

        ushort[] expected =
            [StreamCommandKey.ExchangeCommandVersions, StreamCommandKey.Create, StreamCommandKey.Metadata];
        broker.Connections.Last().Frames.TakeLast(3).Select(frame => frame.Key).Should().Equal(expected);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ATopologyThatHangsDoesNotBlockTheCloseAsync()
    {
        var started = new TaskCompletionSource();
        var broker = new TestBroker();
        var client = broker.CreateClient(options => options with
        {
            Topology = async (
                _,
                _) =>
            {
                started.SetResult();
                await new TaskCompletionSource().Task;
            },
        });
        var connecting = client.ConnectAsync();
        await started.Task;

        await client.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<ObjectDisposedException>();
    }
}
