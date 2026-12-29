using System;
using System.Buffers.Binary;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Connections;

public sealed class MalformedInputTest
{
    [Theory(Timeout = Limits.Test)]
    [InlineData("00000000 0017 0001")]
    [InlineData("00000003 0017 0001")]
    [InlineData("00100001 0003 0001")]
    [InlineData("7fffffff 0003 0001")]
    [InlineData("ffffffff 0008 0001")]
    [InlineData("10000001 0008 0001")]
    [InlineData("00000004 0003 0001")]
    [InlineData("0000000d 0003 0001 00 00000002 00000000")]
    [InlineData("00000009 0003 0001 00 ffffff00")]
    [InlineData("00000009 0004 0001 00 00000001")]
    [InlineData("00000004 0008 0001")]
    [InlineData("00000005 0008 0002 00")]
    [InlineData("00000008 0010 0001 0006 0005")]
    [InlineData("00000008 0010 0001 0006 8000")]
    [InlineData("00000008 001a 0001 00000001")]
    [InlineData("0000000a 0016 0001 00000001 0001")]
    [InlineData("00000006 800d 0001 0000")]
    [InlineData("00000008 0014 0001 00100000")]
    public async Task ADamagedFrameEndsTheConnectionAsync(string bytes)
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

        peer.Send(Hex.Parse(bytes));

        await connection.Completion;
        connection.Frames.CloseReason.Should().BeOfType<HareProtocolException>();
        (await FluentActions.Awaiting(() => pending).Should().ThrowAsync<ConnectionClosedException>())
            .Which.InnerException.Should()
            .BeOfType<HareProtocolException>();
        peer.Transport.IsAborted.Should().BeTrue();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData("0001 7fffffff")]
    [InlineData("0001 00000001 0005 61")]
    [InlineData("0001 000000")]
    [InlineData("00")]
    public async Task ADamagedAnswerFailsItsRequestAndEndsTheConnectionAsync(string content)
    {
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Partitions,
        };
        await using var connection = await TestConnections.OpenAsync(broker);
        var pending = connection.GetPartitionsAsync("s", CancellationToken.None);
        var peer = await broker.WaitForAsync(StreamCommandKey.Partitions);
        var request = peer.Get(StreamCommandKey.Partitions).Single();

        peer.Send(
            StreamCommandKey.Partitions | StreamCommandKey.ResponseFlag,
            new WireWriter().U32(request.CorrelationId).Bytes(Hex.Parse(content)));

        await FluentActions.Awaiting(() => pending).Should().ThrowAsync<HareProtocolException>();
        await connection.Completion;
        connection.Frames.CloseReason.Should().BeOfType<HareProtocolException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnAnswerToAnotherCommandEndsTheConnectionAsync()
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

        peer.Reply(
            peer.Get(StreamCommandKey.Create).Single() with
            {
                Key = StreamCommandKey.Delete,
            },
            1);

        await FluentActions.Awaiting(() => pending).Should().ThrowAsync<HareProtocolException>();
        await connection.Completion;
    }

    [Fact(Timeout = Limits.Test)]
    public async Task FramesCanArriveInAnyPiecesAsync()
    {
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Partitions,
        };
        await using var connection = await TestConnections.OpenAsync(broker);
        var pending = connection.GetPartitionsAsync("s", CancellationToken.None);
        var peer = await broker.WaitForAsync(StreamCommandKey.Partitions);
        var answer = BrokerScript.Respond(
            peer.Get(StreamCommandKey.Partitions).Single(),
            1,
            static writer => writer.Strings(["a", "b"]));

        foreach (var value in Hex.Parse("00000004 0017 0001").Concat(answer))
        {
            peer.Send([value]);
        }

        (await pending).Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RandomBytesAlwaysEndTheConnectionAsync()
    {
        var random = new Random(4711);
        for (var i = 0; i < 300; i++)
        {
            var broker = new TestBroker();
            await using var connection = await TestConnections.OpenAsync(broker);
            var peer = broker.Connections.Single();
            for (var j = 0; j < 20; j++)
            {
                var frame = new byte[random.Next(8, 60)];
                random.NextBytes(frame);
                BinaryPrimitives.WriteUInt32BigEndian(frame, (uint)(frame.Length - 4));
                BinaryPrimitives.WriteUInt16BigEndian(
                    frame.AsSpan(4),
                    (ushort)(random.Next(0, 0x20) | (random.Next(2) == 0 ? 0 : StreamCommandKey.ResponseFlag)));
                peer.Send(frame);
            }

            peer.Drop();

            await connection.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            connection.Frames.CloseReason.Should()
                .Match(reason => reason is HareProtocolException || reason is ConnectionClosedException);
        }
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheClientConnectsAgainAfterDamagedInputAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await client.ConnectAsync();

        broker.Connections.Single().Send(Hex.Parse("7fffffff 0003 0001"));

        await broker.WaitForConnectionAsync(1);
        (await client.Topology.StreamExistsAsync("s")).Should().BeTrue();
        broker.Transports.OpenCount.Should().Be(1);
    }
}
