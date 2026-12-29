using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Connections;

public sealed class RequestTest
{
    private static readonly Dictionary<ushort, Func<IStreamRequestChannel, Task>> Requests = new()
    {
        [StreamCommandKey.DeclarePublisher] =
            async c => await c.DeclarePublisherAsync(0, "r", "s", CancellationToken.None),
        [StreamCommandKey.QueryPublisherSequence] =
            async c => await c.QueryPublisherSequenceAsync("r", "s", CancellationToken.None),
        [StreamCommandKey.DeletePublisher] = async c => await c.DeletePublisherAsync(0, CancellationToken.None),
        [StreamCommandKey.Subscribe] =
            async c => await c.SubscribeAsync(0, "s", StreamOffset.First, 1, [], CancellationToken.None),
        [StreamCommandKey.QueryOffset] = async c => await c.QueryOffsetAsync("r", "s", CancellationToken.None),
        [StreamCommandKey.Unsubscribe] = async c => await c.UnsubscribeAsync(0, CancellationToken.None),
        [StreamCommandKey.Create] = async c => await c.CreateAsync("s", [], CancellationToken.None),
        [StreamCommandKey.Delete] = async c => await c.DeleteAsync("s", CancellationToken.None),
        [StreamCommandKey.Metadata] = async c => await c.GetMetadataAsync(["s"], CancellationToken.None),
        [StreamCommandKey.Route] = async c => await c.GetRouteAsync("k", "s", CancellationToken.None),
        [StreamCommandKey.Partitions] = async c => await c.GetPartitionsAsync("s", CancellationToken.None),
        [StreamCommandKey.StreamStats] = async c => await c.GetStatisticsAsync("s", CancellationToken.None),
        [StreamCommandKey.CreateSuperStream] =
            async c => await c.CreateSuperStreamAsync("s", ["p"], ["k"], [], CancellationToken.None),
        [StreamCommandKey.DeleteSuperStream] = async c => await c.DeleteSuperStreamAsync("s", CancellationToken.None),
        [StreamCommandKey.ResolveOffsetSpec] = async c =>
            await c.ResolveOffsetAsync("s", StreamOffset.Last, CancellationToken.None),
    };

    [Fact(Timeout = Limits.Test)]
    public async Task ALostConnectionEndsEveryPendingRequestAsync()
    {
        foreach (var (key, request) in Requests)
        {
            var broker = new TestBroker
            {
                Intercept = (
                    _,
                    frame) => frame.Key == key,
            };
            await using var connection = await TestConnections.OpenAsync(broker);
            var pending = request(connection);
            var peer = await broker.WaitForAsync(key);
            pending.IsCompleted.Should().BeFalse();

            peer.Drop();

            await FluentActions.Awaiting(() => pending).Should().ThrowAsync<ConnectionClosedException>();
            broker.Transports.Transports.Single().IsAborted.Should().BeTrue();
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task EveryRefusalNamesTheCommandAndTheCodeAsync()
    {
        foreach (var (key, request) in Requests.Where(pair => pair.Key != StreamCommandKey.Metadata))
        {
            var broker = new TestBroker();
            broker.Script.Codes[key] = 16;
            await using var connection = await TestConnections.OpenAsync(broker);

            var error = (await FluentActions.Awaiting(() => request(connection)).Should().ThrowAsync<BrokerException>())
                .Which;

            error.Code.Should().Be(16);
            error.Message.Should().Contain(StreamCommandKey.GetName(key));
            connection.IsOpen.Should().BeTrue();
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ARequestTimesOutAndALateAnswerIsIgnoredAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Create,
        };
        await using var connection = await TestConnections.OpenAsync(
            broker,
            static options => options with
            {
                RequestTimeout = TimeSpan.FromSeconds(3),
            },
            time);
        var pending = connection.CreateAsync("s", [], CancellationToken.None);
        var peer = await broker.WaitForAsync(StreamCommandKey.Create);

        time.Advance(TimeSpan.FromSeconds(3));

        await FluentActions.Awaiting(() => pending).Should().ThrowAsync<TimeoutException>().WithMessage("*Create*");
        peer.Reply(peer.Get(StreamCommandKey.Create).Single(), 1);
        await connection.DeleteAsync("s", CancellationToken.None);
        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACanceledRequestLeavesTheConnectionUsableAsync()
    {
        using var stop = new CancellationTokenSource();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Create,
        };
        await using var connection = await TestConnections.OpenAsync(broker);
        var pending = connection.CreateAsync("s", [], stop.Token);
        var peer = await broker.WaitForAsync(StreamCommandKey.Create);

        await stop.CancelAsync();

        await FluentActions.Awaiting(() => pending).Should().ThrowAsync<OperationCanceledException>();
        peer.Reply(peer.Get(StreamCommandKey.Create).Single(), 1);
        await connection.DeleteAsync("s", CancellationToken.None);
        await FluentActions.Awaiting(() => connection.CreateAsync("s", [], stop.Token))
            .Should()
            .ThrowAsync<OperationCanceledException>();
        peer.Get(StreamCommandKey.Create).Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnAnswerThatNobodyWaitsForIsIgnoredAsync()
    {
        var broker = new TestBroker();
        await using var connection = await TestConnections.OpenAsync(broker);
        var peer = broker.Connections.Single();

        peer.Reply(new ClientFrame(StreamCommandKey.Create, 1, Hex.Parse("7fffffff")), 1);
        peer.Send(Hex.Parse("00000007 8009 0001 0004 01"));
        peer.Send(Hex.Parse("00000005 00ff 0001 01"));
        peer.Confirm(3, 1, 2);
        peer.Reject(3, 1, 1);
        peer.Deliver(3, TestChunk.Of(0, "a").ToArray());
        await connection.DeleteAsync("s", CancellationToken.None);

        connection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ConcurrentRequestsGetTheirOwnAnswersInAnyOrderAsync()
    {
        const int count = 50;
        var requests = new List<ClientFrame>();
        var broker = new TestBroker
        {
            Intercept = AnswerInReverse,
        };
        await using var connection = await TestConnections.OpenAsync(broker);

        var answers = await Task.WhenAll(
            Enumerable.Range(0, count)
                .Select(i =>
                    connection.QueryPublisherSequenceAsync(new string('x', i), "s", CancellationToken.None)));

        answers.Should().Equal(Enumerable.Range(0, count).Select(i => (ulong)i));
        return;

        bool AnswerInReverse(
            BrokerConnection peer,
            ClientFrame frame)
        {
            if (frame.Key != StreamCommandKey.QueryPublisherSequence)
            {
                return false;
            }

            requests.Add(frame);
            foreach (var request in requests.Count == count ? requests.AsEnumerable().Reverse() : [])
            {
                peer.Reply(request, 1, writer => writer.U64((ulong)request.ReadRequest().Str().Length));
            }

            return true;
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheReasonOfABrokerCloseReachesTheCallerAndTheCloseIsAnsweredLastAsync()
    {
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Create,
        };
        await using var connection = await TestConnections.OpenAsync(broker);
        var pending = connection.CreateAsync("s", [], CancellationToken.None);
        var peer = await broker.WaitForAsync(StreamCommandKey.Create);

        peer.Send(StreamCommandKey.Close, new WireWriter().U32(77).U16(16).Str("maintenance"));
        await peer.WaitForAsync(StreamCommandKey.Close | StreamCommandKey.ResponseFlag);
        var later = () => connection.DeleteAsync("s", CancellationToken.None);
        await later.Should().ThrowAsync<ConnectionClosedException>();
        peer.Drop();

        (await FluentActions.Awaiting(() => pending).Should().ThrowAsync<ConnectionClosedException>())
            .WithMessage("*maintenance*16*");
        await connection.Completion;
        await broker.Transports.BrokerCompletion;
        var last = peer.Frames.Last();
        last.Key.Should().Be(StreamCommandKey.Close | StreamCommandKey.ResponseFlag);
        last.CorrelationId.Should().Be(77);
    }
}
