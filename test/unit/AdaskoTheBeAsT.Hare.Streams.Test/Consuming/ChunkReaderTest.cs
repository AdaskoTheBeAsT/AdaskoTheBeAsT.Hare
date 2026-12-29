using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO.Compression;
using System.Linq;
using System.Text;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Streams.Consuming;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Consuming;

public sealed class ChunkReaderTest
{
    private const int GZip = 1;

    [Fact]
    public void ReadsTheBytesOfTheDocumentation()
    {
        // Magic, type, one entry, one record, timestamp, epoch, first offset, CRC, data, trailer, filter, reserved.
        var chunk = Hex.Parse(
            "50 00 0001 00000001 0000018bcfe56800 0000000000000001 000000000000002a"
            + "00000000 0000000b 00000000 00 000000 00000007 005375a0026869");
        var reader = CreateReader(verifiesChecksums: false);

        reader.Open(chunk);

        reader.MoveNext().Should().BeTrue();
        reader.Offset.Should().Be(42);
        reader.EndOffset.Should().Be(43);
        reader.Timestamp.Should().Be(DateTimeOffset.FromUnixTimeSeconds(1_700_000_000));
        Text(reader).Should().Be("hi");
        reader.MoveNext().Should().BeFalse();
        reader.Close();
    }

    [Fact]
    public void ReadsPlainEntriesAndBatchesInOrder()
    {
        string[] packed = ["b", "c"];
        var records = TestChunk.Join(packed);
        var compressed = Compress(TestChunk.Join(["d", "e", "f"]));
        var chunk = TestChunk.OfEntries(
            100,
            records: 7,
            TestChunk.Entry(TestChunk.Message("a")),
            TestChunk.Batch(0, 2, (uint)records.Length, records),
            TestChunk.Batch(GZip, 3, (uint)TestChunk.Join(["d", "e", "f"]).Length, compressed),
            TestChunk.Entry(TestChunk.Message("g")));
        string[] expected = ["100:a", "101:b", "102:c", "103:d", "104:e", "105:f", "106:g"];

        ReadAll(CreateReader(), chunk.ToArray()).Should().Equal(expected);
    }

    [Fact]
    public void OneReaderReadsManyChunks()
    {
        var reader = CreateReader();
        string[] first = ["5:a"];
        string[] second = ["9:b", "10:c"];

        ReadAll(reader, TestChunk.Of(5, "a").ToArray()).Should().Equal(first);
        ReadAll(reader, TestChunk.Of(9, "b", "c").ToArray()).Should().Equal(second);
    }

    [Fact]
    public void SkipsTheFilterWhenItIsThereAndAcceptsThatItIsNot()
    {
        string[] expected = ["1:a"];
        var chunk = TestChunk.Of(1, "a") with
        {
            FilterSize = 16,
        };

        ReadAll(CreateReader(), chunk.ToArray()).Should().Equal(expected);
        ReadAll(
                CreateReader(),
                (chunk with
                {
                    Filter = new byte[16],
                }).ToArray())
            .Should()
            .Equal(expected);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void ChunksOfTheBrokerItselfHaveNoMessagesButMoveTheOffset(byte type)
    {
        var reader = CreateReader();

        reader.Open(
            (TestChunk.Of(7, "a", "b") with
            {
                Type = type,
            }).ToArray());

        reader.EndOffset.Should().Be(9);
        reader.MoveNext().Should().BeFalse();
    }

    [Fact]
    public void AWrongChecksumIsFoundUnlessTheCheckIsOff()
    {
        var chunk = (TestChunk.Of(1, "a") with
        {
            Checksum = 1,
        }).ToArray();
        string[] expected = ["1:a"];

        var checking = () => CreateReader().Open(chunk);

        checking.Should().Throw<HareProtocolException>().WithMessage("*checksum*");
        ReadAll(CreateReader(verifiesChecksums: false), chunk).Should().Equal(expected);
    }

    [Fact]
    public void WrongHeadersAreRefused()
    {
        var good = TestChunk.Of(1, "a", "b");
        TestChunk[] chunks =
        [
            good with
            {
                Magic = 0x51,
            },
            good with
            {
                Type = 3,
            },
            good with
            {
                Timestamp = -1,
            },
            good with
            {
                Timestamp = long.MaxValue,
            },
            good with
            {
                FirstOffset = ulong.MaxValue - 1,
            },
            good with
            {
                DataLength = 5,
            },
            good with
            {
                DataLength = uint.MaxValue,
            },
            good with
            {
                Filter = new byte[4],
                FilterSize = 5,
            },
            good with
            {
                Records = 1,
            },
            good with
            {
                Records = 3,
            },
            good with
            {
                Records = uint.MaxValue,
            },
            good with
            {
                Entries = 1,
            },
            good with
            {
                Entries = 3,
            },
        ];

        foreach (var chunk in chunks)
        {
            Reading(chunk.ToArray()).Should().Throw<HareProtocolException>(chunk.ToString());
        }
    }

    [Fact]
    public void WrongEntriesAreRefused()
    {
        var records = TestChunk.Join(["a", "b"]);
        var length = (uint)records.Length;
        byte[][] entries =
        [
            Hex.Parse("0000"),
            Hex.Parse("7fffffff 61"),
            Hex.Parse("80 0002 0000"),
            TestChunk.Batch(0, 2, length - 1, records),
            TestChunk.Batch(0, 1, length, records),
            TestChunk.Batch(0, 3, length, records),
            TestChunk.Batch(GZip, 2, length, records),
            TestChunk.Batch(GZip, 2, length - 1, Compress(records)),
            TestChunk.Batch(GZip, 2, length + 1, Compress(records)),
            Hex.Parse("80 0001 00000008 7fffffff"),
        ];

        foreach (var entry in entries)
        {
            Reading(TestChunk.OfEntries(0, 2, entry).ToArray())
                .Should()
                .Throw<HareProtocolException>(Convert.ToHexString(entry));
        }
    }

    [Fact]
    public void ABatchLargerThanTheLimitIsRefusedBeforeItIsUnpacked()
    {
        var content = new byte[2000];
        var chunk = TestChunk.OfEntries(0, 1, TestChunk.Batch(GZip, 1, 2000, Compress(content))).ToArray();

        Reading(chunk, maxUncompressedSize: 1999).Should().Throw<HareProtocolException>().WithMessage("*2000*1999*");
    }

    [Fact]
    public void AnUnknownCompressionNamesTheMissingCodec()
    {
        var chunk = TestChunk.OfEntries(0, 1, TestChunk.Batch(2, 1, 1, [0])).ToArray();

        Reading(chunk).Should().Throw<NotSupportedException>().WithMessage("*Snappy*CompressionCodecs*");
    }

    [Fact]
    public void RandomBytesNeverCauseAnotherException()
    {
        var random = new Random(4711);
        var records = TestChunk.Join(["a", "b", "c"]);
        var original = TestChunk.OfEntries(
                1,
                records: 7,
                TestChunk.Entry(TestChunk.Message("x")),
                TestChunk.Batch(0, 3, (uint)records.Length, records),
                TestChunk.Batch(GZip, 3, (uint)records.Length, Compress(records)))
            .ToArray();
        for (var i = 0; i < 20_000; i++)
        {
            var damaged = original.ToArray();
            for (var j = random.Next(1, 5); j > 0; j--)
            {
                damaged[random.Next(damaged.Length)] = (byte)random.Next(256);
            }

            var length = random.Next(4) == 0 ? random.Next(damaged.Length) : damaged.Length;
            var failure = Record.Exception(() => ReadAll(
                CreateReader(verifiesChecksums: false, maxUncompressedSize: 100_000),
                damaged[..length]));

            (failure is null or HareProtocolException or NotSupportedException).Should().BeTrue(failure?.ToString());
        }
    }

    private static Action Reading(
        byte[] chunk,
        int maxUncompressedSize = 1024 * 1024) =>
        () => ReadAll(CreateReader(verifiesChecksums: true, maxUncompressedSize), chunk);

    private static ChunkReader CreateReader(
        bool verifiesChecksums = true,
        int maxUncompressedSize = 1024 * 1024) =>
        new(new CompressionCodecs([]), verifiesChecksums, maxUncompressedSize);

    private static List<string> ReadAll(
        ChunkReader reader,
        byte[] chunk)
    {
        var messages = new List<string>();
        try
        {
            reader.Open(chunk);
            while (reader.MoveNext())
            {
                messages.Add(string.Create(CultureInfo.InvariantCulture, $"{reader.Offset}:{Text(reader)}"));
            }
        }
        finally
        {
            reader.Close();
        }

        return messages;
    }

    private static string Text(ChunkReader reader) =>
        reader.Message.Length == 0 || reader.Message.Span[0] != 0
            ? "?"
            : Encoding.UTF8.GetString(AmqpMessageView.Parse(reader.Message).Body.Span);

    private static byte[] Compress(byte[] content)
    {
        using var writer = new PooledBufferWriter();
        new GZipCompressionCodec(CompressionLevel.SmallestSize).Compress(content, writer);
        return writer.WrittenSpan.ToArray();
    }
}
