using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Protocol;

/// <summary>
/// Compares each request with the bytes of the protocol documentation. The expected bytes start after the size field.
/// The strings are "s" (0001 73) and "ref" (0003 726566).
/// </summary>
public sealed class RequestEncodingTest
{
    private const string Accepted = "0001";

    private static readonly KeyValuePair<string, string>[] Properties = [new("a", "b")];

    [Fact]
    public async Task DeclarePublisherAsync()
    {
        await RequestAsync(
            channel => channel.DeclarePublisherAsync(5, "ref", "s", CancellationToken.None),
            "0001 0001 00000001 05 0003 726566 0001 73",
            Accepted);
        await RequestAsync(
            channel => channel.DeclarePublisherAsync(5, reference: null, "s", CancellationToken.None),
            "0001 0001 00000001 05 0000 0001 73",
            Accepted);
    }

    [Fact]
    public async Task QueryPublisherSequenceAsync()
    {
        var sequence = await RequestAsync(
            channel => channel.QueryPublisherSequenceAsync("ref", "s", CancellationToken.None),
            "0005 0001 00000001 0003 726566 0001 73",
            "0001 0000000000000109");

        sequence.Should().Be(0x109);
    }

    [Fact]
    public async Task DeletePublisherAsync() =>
        (await RequestAsync(
            channel => channel.DeletePublisherAsync(5, CancellationToken.None),
            "0006 0001 00000001 05",
            Accepted)).Should()
        .BeTrue();

    [Fact]
    public async Task SubscribeAsync()
    {
        (StreamOffset Offset, string Bytes)[] cases =
        [
            (StreamOffset.First, "0001"),
            (StreamOffset.Last, "0002"),
            (StreamOffset.Next, "0003"),
            (StreamOffset.At(258), "0004 0000000000000102"),
            (StreamOffset.At(DateTimeOffset.UnixEpoch.AddSeconds(1)), "0005 00000000000003e8"),
        ];
        foreach (var (offset, bytes) in cases)
        {
            await RequestAsync(
                channel => channel.SubscribeAsync(7, "s", offset, 10, Properties, CancellationToken.None),
                $"0007 0001 00000001 07 0001 73 {bytes} 000a 00000001 0001 61 0001 62",
                Accepted);
        }
    }

    [Fact]
    public async Task UnsubscribeAsync() =>
        (await RequestAsync(
            channel => channel.UnsubscribeAsync(7, CancellationToken.None),
            "000c 0001 00000001 07",
            Accepted)).Should()
        .BeTrue();

    [Theory]
    [InlineData("0001 0000000000000009", 9UL)]
    [InlineData("0013 0000000000000000", null)]
    public async Task QueryOffsetAsync(
        string response,
        ulong? expected)
    {
        var offset = await RequestAsync(
            channel => channel.QueryOffsetAsync("ref", "s", CancellationToken.None),
            "000b 0001 00000001 0003 726566 0001 73",
            response);

        offset.Should().Be(expected);
    }

    [Theory]
    [InlineData("0001 0004 0000000000000005", 5UL)]
    [InlineData("0013", null)]
    public async Task ResolveOffsetAsync(
        string response,
        ulong? expected)
    {
        var offset = await RequestAsync(
            channel => channel.ResolveOffsetAsync("s", StreamOffset.Last, CancellationToken.None),
            "001f 0001 00000001 0001 73 0002 00000000",
            response);

        offset.Should().Be(expected);
    }

    [Fact]
    public async Task AResolvedOffsetMustBeANumberAsync()
    {
        var channel = new RecordingChannel(Hex.Parse("0001 0003"));

        var resolving = () => channel.ResolveOffsetAsync("s", StreamOffset.Next, CancellationToken.None);

        await resolving.Should().ThrowAsync<HareProtocolException>();
    }

    [Theory]
    [InlineData("0001", true)]
    [InlineData("0005", false)]
    public async Task CreateAsync(
        string response,
        bool expected)
    {
        var isCreated = await RequestAsync(
            channel => channel.CreateAsync("s", Properties, CancellationToken.None),
            "000d 0001 00000001 0001 73 00000001 0001 61 0001 62",
            response);

        isCreated.Should().Be(expected);
    }

    [Fact]
    public async Task DeleteAsync() =>
        (await RequestAsync(
            channel => channel.DeleteAsync("s", CancellationToken.None),
            "000e 0001 00000001 0001 73",
            Accepted)).Should()
        .BeTrue();

    [Fact]
    public async Task CreateAndDeleteSuperStreamAsync()
    {
        await RequestAsync(
            channel => channel.CreateSuperStreamAsync("s", ["p", "q"], ["0", "1"], Properties, CancellationToken.None),
            "001d 0001 00000001 0001 73 00000002 0001 70 0001 71 00000002 0001 30 0001 31 00000001 0001 61 0001 62",
            Accepted);
        await RequestAsync(
            channel => channel.DeleteSuperStreamAsync("s", CancellationToken.None),
            "001e 0001 00000001 0001 73",
            Accepted);
    }

    [Fact]
    public async Task MetadataAsync()
    {
        var streams = await RequestAsync(
            channel => channel.GetMetadataAsync(["s", "t"], CancellationToken.None),
            "000f 0001 00000001 00000002 0001 73 0001 74",
            "00000002 0000 0001 68 000015b0 0003 0001 69 000015b1 00000002 0001 73 0001 0003 00000002 0000 0009 0001 74 0002 ffff 00000000");

        streams["s"].Code.Should().Be(StreamResponseCode.Ok);
        streams["s"].Leader.Should().Be(new HareEndpoint("i", 5553));
        streams["s"].Replicas.Should().ContainSingle().Which.Should().Be(new HareEndpoint("h", 5552));
        streams["t"].Code.Should().Be(StreamResponseCode.StreamDoesNotExist);
        streams["t"].Leader.Should().BeNull();
    }

    [Theory]
    [InlineData("00000001 0000 0000 000015b0 00000000")]
    [InlineData("00000001 0000 0001 68 00000000 00000000")]
    [InlineData("00000001 0000 0001 68 00010000 00000000")]
    public async Task MetadataWithAWrongAddressIsRefusedAsync(string response)
    {
        var channel = new RecordingChannel(Hex.Parse(response));

        var asking = () => channel.GetMetadataAsync(["s"], CancellationToken.None);

        await asking.Should().ThrowAsync<HareProtocolException>();
    }

    [Fact]
    public async Task PartitionsAndRouteAsync()
    {
        string[] expected = ["a", "b"];
        var partitions = await RequestAsync(
            channel => channel.GetPartitionsAsync("s", CancellationToken.None),
            "0019 0001 00000001 0001 73",
            "0001 00000002 0001 61 0001 62");
        var route = await RequestAsync(
            channel => channel.GetRouteAsync("k", "s", CancellationToken.None),
            "0018 0001 00000001 0001 6b 0001 73",
            "0001 00000002 0001 61 0001 62");

        partitions.Should().Equal(expected);
        route.Should().Equal(expected);
    }

    [Fact]
    public async Task StatisticsAsync()
    {
        var statistics = await RequestAsync(
            channel => channel.GetStatisticsAsync("s", CancellationToken.None),
            "001c 0001 00000001 0001 73",
            "0001 00000002 0001 61 0000000000000002 0001 62 ffffffffffffffff");

        statistics.Should()
            .BeEquivalentTo(
                new Dictionary<string, long>(StringComparer.Ordinal)
                {
                    ["a"] = 2,
                    ["b"] = -1,
                });
    }

    [Fact]
    public async Task PeerPropertiesAsync()
    {
        var properties = await RequestAsync(
            channel => channel.ExchangePropertiesAsync(Properties, CancellationToken.None),
            "0011 0001 00000001 00000001 0001 61 0001 62",
            "0001 00000001 0001 63 0001 64");

        properties.Should().ContainSingle().Which.Should().Be(new KeyValuePair<string, string>("c", "d"));
    }

    [Fact]
    public async Task SaslAsync()
    {
        var mechanisms = await RequestAsync(
            channel => channel.GetSaslMechanismsAsync(CancellationToken.None),
            "0012 0001 00000001",
            "0001 00000001 0005 504c41494e");
        await RequestAsync(
            channel => channel.AuthenticateAsync("PLAIN", [0, 0x75, 0, 0x70], CancellationToken.None),
            "0013 0001 00000001 0005 504c41494e 00000004 00750070",
            Accepted);

        mechanisms.Should().ContainSingle().Which.Should().Be("PLAIN");
    }

    [Theory]
    [InlineData("0001", 0)]
    [InlineData("0001 00000001 0001 61 0001 62", 1)]
    public async Task OpenAsync(
        string response,
        int expectedCount)
    {
        var properties = await RequestAsync(
            channel => channel.OpenAsync("/", CancellationToken.None),
            "0015 0001 00000001 0001 2f",
            response);

        properties.Should().HaveCount(expectedCount);
    }

    [Fact]
    public async Task ExchangeCommandVersionsAsync()
    {
        var versions = await RequestAsync(
            channel => channel.ExchangeCommandVersionsAsync([new CommandVersionRange(2, 1, 2)], CancellationToken.None),
            "001b 0001 00000001 00000001 0002 0001 0002",
            "0001 00000001 0008 0001 0003");

        versions.Should().ContainSingle().Which.Should().Be(new CommandVersionRange(8, 1, 3));
    }

    [Fact]
    public async Task CloseAsync() =>
        (await RequestAsync(
            channel => channel.RequestAsync(
                StreamCommandKey.Close,
                "bye",
                StreamRequests.WriteClose,
                StreamRequests.ReadNothing,
                CancellationToken.None),
            "0016 0001 00000001 0001 0003 627965",
            Accepted)).Should()
        .BeTrue();

    [Fact]
    public void ARequestThatDoesNotFitIntoAFrameIsRefused()
    {
        using var writer = new PooledBufferWriter();
        var frame = new RequestFrame<string>(
            StreamCommandKey.Delete,
            1,
            new string('x', 90),
            static (
                buffer,
                name) => StreamFrameWriter.WriteString(buffer, name),
            maxFrameSize: 99);

        var writing = () => frame.Write(writer);

        writing.Should().Throw<ArgumentException>().WithMessage("*Delete*100*99*");
    }

    [Fact]
    public void AStringLongerThanTheProtocolAllowsIsRefused()
    {
        using var writer = new PooledBufferWriter();

        var writing = () => StreamFrameWriter.WriteString(writer, new string('x', 32_768));

        writing.Should().Throw<ArgumentException>();
    }

    private static async Task<TResult> RequestAsync<TResult>(
        Func<IStreamRequestChannel, Task<TResult>> request,
        string expected,
        string response)
    {
        var channel = new RecordingChannel(Hex.Parse(response));
        var result = await request(channel);
        var content = Hex.Parse(expected);
        channel.Request.Should().Equal([0, 0, 0, (byte)content.Length, .. content]);
        return result;
    }
}
