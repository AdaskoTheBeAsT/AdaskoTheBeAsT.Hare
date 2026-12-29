using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.IO.Hashing;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test;

public sealed class CompressionCodecTest
{
    private static readonly byte[] Content = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("message ", 500)));

    [Fact]
    public void GZip() => CheckRoundTrip(new GZipCompressionCodec(), StreamCompression.GZip);

    [Fact]
    public void Snappy() => CheckRoundTrip(new SnappyCompressionCodec(), StreamCompression.Snappy);

    [Fact]
    public void Lz4() => CheckRoundTrip(new Lz4CompressionCodec(), StreamCompression.Lz4);

#if NET11_0_OR_GREATER
    [Fact]
    public void Zstandard() => CheckRoundTrip(new ZstandardCompressionCodec(), StreamCompression.Zstandard);
#endif

    [Fact]
    public void Crc32CMatchesRfc3720Vectors()
    {
        Crc32C.Hash(new byte[32]).Should().Be(0x8a9136aaU);
        Crc32C.Hash(Enumerable.Repeat((byte)0xFF, 32).ToArray()).Should().Be(0x62a8ab43U);
        Crc32C.Hash(Enumerable.Range(0, 32).Select(static i => (byte)i).ToArray()).Should().Be(0x46dd794eU);
        Crc32C.Hash(Enumerable.Range(0, 32).Select(static i => (byte)(31 - i)).ToArray()).Should().Be(0x113fdb5cU);
        Crc32C.Hash("123456789"u8).Should().Be(0xe3069283U);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(12)]
    [InlineData(13)]
    [InlineData(60)]
    [InlineData(61)]
    [InlineData(256)]
    [InlineData(65536)]
    [InlineData(65537)]
    [InlineData(150000)]
    public void SnappyAndLz4RoundTripBoundarySizes(int length)
    {
        var random = new Random(length + 17);
        var mixed = new byte[length];
        for (var i = 0; i < length; i++)
        {
            mixed[i] = i % 1024 < 512 ? (byte)(i % 13) : (byte)random.Next(256);
        }

        var incompressible = new byte[length];
        random.NextBytes(incompressible);

        var runLength = Enumerable.Repeat((byte)0xAB, length).ToArray();

        foreach (var codec in new ICompressionCodec[]
                 {
                     new SnappyCompressionCodec(),
                     new Lz4CompressionCodec(),
                 })
        {
            foreach (var sample in new[]
                     {
                         mixed,
                         incompressible,
                         runLength,
                     })
            {
                using var compressed = new PooledBufferWriter();
                codec.Compress(sample, compressed);
                var restored = new byte[sample.Length];
                codec.Decompress(compressed.WrittenMemory, restored).Should().Be(sample.Length);
                restored.Should().Equal(sample);
            }
        }
    }

    [Fact]
    public void SnappyHandlesFramingFeaturesAndRejectsCorruption()
    {
        var codec = new SnappyCompressionCodec();
        using var baseCompressed = new PooledBufferWriter();
        codec.Compress("hello hello hello hello"u8.ToArray(), baseCompressed);
        var frame = baseCompressed.WrittenSpan.ToArray();
        frame[..10].Should().Equal(0xFF, 0x06, 0x00, 0x00, 0x73, 0x4E, 0x61, 0x50, 0x70, 0x59);

        // Concatenate padding (0xFE), reserved skippable (0x80), and repeated stream identifier (0xFF).
        byte[] extras = [0xFE, 0x02, 0x00, 0x00, 0x00, 0x00, 0x80, 0x01, 0x00, 0x00, 0x99];
        var extended = frame.Concat(extras).Concat(frame).ToArray();
        var restored = new byte[46];
        codec.Decompress(extended, restored).Should().Be(46);
        Encoding.UTF8.GetString(restored).Should().Be("hello hello hello hellohello hello hello hello");

        // Corrupt checksum byte.
        var badCrc = frame.ToArray();
        badCrc[14] ^= 0x01;
        FluentActions.Invoking(() => codec.Decompress(badCrc, new byte[23]))
            .Should()
            .Throw<InvalidDataException>();

        // Reserved unskippable chunk (0x02).
        var unskippable = frame.Concat(
                new byte[]
                {
                    0x02,
                    0x00,
                    0x00,
                    0x00,
                })
            .ToArray();
        FluentActions.Invoking(() => codec.Decompress(unskippable, new byte[23]))
            .Should()
            .Throw<InvalidDataException>();

        // Raw block using 4-byte copy offset (tag type 3): literal "abcd", then copy-4 offset=4 len=4 -> "abcdabcd".
        byte[] rawBlock = [0x08, 0x0C, (byte)'a', (byte)'b', (byte)'c', (byte)'d', 0x0F, 0x04, 0x00, 0x00, 0x00];
        var maskedCrc = Crc32C.Mask(Crc32C.Hash("abcdabcd"u8));
        var chunk = new byte[10 + 4 + 4 + rawBlock.Length];
        frame[..10].CopyTo(chunk, 0);
        chunk[10] = 0x00;
        var chunkLength = 4 + rawBlock.Length;
        chunk[11] = (byte)chunkLength;
        chunk[12] = (byte)(chunkLength >> 8);
        chunk[13] = (byte)(chunkLength >> 16);
        BinaryPrimitives.WriteUInt32LittleEndian(chunk.AsSpan(14), maskedCrc);
        rawBlock.CopyTo(chunk, 18);
        var decoded4 = new byte[8];
        codec.Decompress(chunk, decoded4).Should().Be(8);
        Encoding.UTF8.GetString(decoded4).Should().Be("abcdabcd");
    }

    [Fact]
    public void Lz4HandlesFrameFeaturesAndRejectsCorruption()
    {
        var codec = new Lz4CompressionCodec();
        using var baseCompressed = new PooledBufferWriter();
        codec.Compress("abcdefabcdefabcdefabcdef"u8.ToArray(), baseCompressed);
        var frame = baseCompressed.WrittenSpan.ToArray();
        BinaryPrimitives.ReadUInt32LittleEndian(frame).Should().Be(0x184D2204U);

        // Concatenate skippable frame + second LZ4 frame.
        var skippable = new byte[11];
        BinaryPrimitives.WriteUInt32LittleEndian(skippable, 0x184D2A55U);
        BinaryPrimitives.WriteUInt32LittleEndian(skippable.AsSpan(4), 3);
        skippable[8] = 1;
        skippable[9] = 2;
        skippable[10] = 3;
        var combined = frame.Concat(skippable).Concat(frame).ToArray();
        var doubled = new byte[48];
        codec.Decompress(combined, doubled).Should().Be(48);
        Encoding.UTF8.GetString(doubled).Should().Be("abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdef");

        // Linked blocks (B.Indep=0), BlockChecksum=1, ContentSize=1, ContentChecksum=1, plus empty uncompressed block.
        var linked = BuildLinkedLz4Frame();
        var linkedOut = new byte[12];
        codec.Decompress(linked, linkedOut).Should().Be(12);
        Encoding.UTF8.GetString(linkedOut).Should().Be("hello!hello!");

        // Corrupt header checksum.
        var badHc = frame.ToArray();
        badHc[6] ^= 0xFF;
        FluentActions.Invoking(() => codec.Decompress(badHc, new byte[24]))
            .Should()
            .Throw<InvalidDataException>();

        // Corrupt content checksum.
        var badCc = frame.ToArray();
        badCc[^1] ^= 0x01;
        FluentActions.Invoking(() => codec.Decompress(badCc, new byte[24]))
            .Should()
            .Throw<InvalidDataException>();

        // DictID flag unsupported.
        var dictFrame = frame.ToArray();
        dictFrame[4] |= 0x01;
        FluentActions.Invoking(() => codec.Decompress(dictFrame, new byte[24]))
            .Should()
            .Throw<InvalidDataException>();
    }

    [Fact]
    public void RandomMutationsOnlyThrowInvalidDataException()
    {
        var random = new Random(1337);
        foreach (var codec in new ICompressionCodec[]
                 {
                     new SnappyCompressionCodec(),
                     new Lz4CompressionCodec(),
                 })
        {
            using var writer = new PooledBufferWriter();
            codec.Compress(Content, writer);
            var original = writer.WrittenSpan.ToArray();
            var destination = new byte[Content.Length];
            for (var i = 0; i < 2_000; i++)
            {
                var damaged = original.ToArray();
                for (var j = random.Next(1, 5); j > 0; j--)
                {
                    damaged[random.Next(damaged.Length)] = (byte)random.Next(256);
                }

                var length = random.Next(4) == 0 ? random.Next(damaged.Length) : damaged.Length;
                var failure = Record.Exception(() => codec.Decompress(damaged.AsMemory(0, length), destination));
                (failure is null or InvalidDataException).Should().BeTrue(failure?.ToString());
            }
        }
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCompression.Snappy)]
    [InlineData(StreamCompression.Lz4)]
    public async Task BuiltInSnappyAndLz4RoundTripThroughPublishAndConsumeAsync(StreamCompression compression)
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var producer = await client.CreateProducerAsync(new StreamProducerOptions("events"));
        ReadOnlyMemory<byte>[] bodies =
        [
            Encoding.UTF8.GetBytes(new string('a', 128)),
            Encoding.UTF8.GetBytes(new string('b', 128)),
            Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("hello-stream-", 20))),
        ];

        await producer.PublishCompressedBatchAsync(bodies, compression);

        var received = broker.Received.Single();
        received.Compression.Should().Be((int)compression);
        received.BatchCount.Should().Be(3);
        var publishBody = broker.Connections
            .SelectMany(static c => c.Get(StreamCommandKey.Publish))
            .Single()
            .Body;
        var batchEntry = publishBody[13..];

        var log = new List<string>();
        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("events")
            {
                Offset = StreamOffset.First,
            },
            (
                delivery,
                _) =>
            {
                log.Add(Encoding.UTF8.GetString(delivery.Body.Span));
                return ValueTask.CompletedTask;
            });

        var consumerConnection = broker.Connections
            .Single(static c => c.Get(StreamCommandKey.Subscribe).Length > 0);
        consumerConnection.Deliver(
            0,
            TestChunk.OfEntries(
                0,
                records: 3,
                batchEntry));

        await Eventually.TrueAsync(() => log.Count == 3, "all three messages are decompressed");
        log.Should().Equal(bodies.Select(static b => Encoding.UTF8.GetString(b.Span)));
    }

    private static byte[] BuildLinkedLz4Frame()
    {
        // Block 1 (uncompressed): "hello!" (6 bytes)
        // Block 2 (empty uncompressed): 0 bytes
        // Block 3 (compressed, linked to block 1): token=0x02 (0 lit, matchLen=6), offset=6, then token=0x00 (0 trailing lit)
        // Wait: LZ4 block format requires last sequence to have only literals, so encode "hello!" as:
        // seq 1: 0 literals, offset=6, matchLen=4 ("hell") -> token=0x00, offset=0x0006
        // seq 2 (final): 2 literals ("o!") -> token=0x20, 'o', '!'
        var block1 = "hello!"u8.ToArray();
        byte[] block3 = [0x00, 0x06, 0x00, 0x20, (byte)'o', (byte)'!'];
        var expectedContent = "hello!hello!"u8.ToArray();

        using var ms = new MemoryStream();
        Span<byte> buf = stackalloc byte[8];
        BinaryPrimitives.WriteUInt32LittleEndian(buf, 0x184D2204U);
        ms.Write(buf[..4]);

        // Descriptor: FLG = 0x5C (Ver=01, B.Indep=0, B.Checksum=1, C.Size=1, C.Checksum=1), BD = 0x40 (64 KiB), ContentSize=12
        Span<byte> desc = stackalloc byte[10];
        desc[0] = 0x5C;
        desc[1] = 0x40;
        BinaryPrimitives.WriteUInt64LittleEndian(desc[2..], 12);
        ms.Write(desc);
        ms.WriteByte((byte)((XxHash32.HashToUInt32(desc) >> 8) & 0xFF));

        // Block 1 uncompressed + checksum
        BinaryPrimitives.WriteUInt32LittleEndian(buf, 0x80000000U | (uint)block1.Length);
        ms.Write(buf[..4]);
        ms.Write(block1);
        BinaryPrimitives.WriteUInt32LittleEndian(buf, XxHash32.HashToUInt32(block1));
        ms.Write(buf[..4]);

        // Block 2 empty uncompressed + checksum
        BinaryPrimitives.WriteUInt32LittleEndian(buf, 0x80000000U);
        ms.Write(buf[..4]);
        BinaryPrimitives.WriteUInt32LittleEndian(buf, XxHash32.HashToUInt32([]));
        ms.Write(buf[..4]);

        // Block 3 compressed (linked) + checksum
        BinaryPrimitives.WriteUInt32LittleEndian(buf, (uint)block3.Length);
        ms.Write(buf[..4]);
        ms.Write(block3);
        BinaryPrimitives.WriteUInt32LittleEndian(buf, XxHash32.HashToUInt32(block3));
        ms.Write(buf[..4]);

        // End mark and content checksum
        BinaryPrimitives.WriteUInt32LittleEndian(buf, 0);
        ms.Write(buf[..4]);
        BinaryPrimitives.WriteUInt32LittleEndian(buf, XxHash32.HashToUInt32(expectedContent));
        ms.Write(buf[..4]);
        return ms.ToArray();
    }

    private static void CheckRoundTrip(
        ICompressionCodec codec,
        StreamCompression expected)
    {
        using var compressed = new PooledBufferWriter();
        codec.Compress(Content, compressed);
        var restored = new byte[Content.Length];

        codec.Compression.Should().Be(expected);
        compressed.WrittenCount.Should().BeLessThan(Content.Length / 10);
        codec.Decompress(compressed.WrittenMemory, restored).Should().Be(Content.Length);
        restored.Should().Equal(Content);

        // The declared size comes from the network, so more data than declared must be noticed.
        var data = compressed.WrittenSpan.ToArray();
        var unpacking = () => codec.Decompress(data, new byte[Content.Length - 1]);
        unpacking.Should().Throw<InvalidDataException>();
        var reading = () => codec.Decompress(
            new byte[]
            {
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
            },
            new byte[10]);
        reading.Should().Throw<Exception>();
    }
}
