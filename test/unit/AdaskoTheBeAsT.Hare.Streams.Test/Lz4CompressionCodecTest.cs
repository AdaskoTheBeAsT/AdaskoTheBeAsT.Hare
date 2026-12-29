using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Globalization;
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

public sealed class Lz4CompressionCodecTest
{
    private static readonly Lz4CompressionLevel[] AllLevels =
    [
        Lz4CompressionLevel.Fast,
        Lz4CompressionLevel.Level3,
        Lz4CompressionLevel.Level4,
        Lz4CompressionLevel.Level5,
        Lz4CompressionLevel.Level6,
        Lz4CompressionLevel.Level7,
        Lz4CompressionLevel.Level8,
        Lz4CompressionLevel.Level9,
        Lz4CompressionLevel.Level10,
        Lz4CompressionLevel.Level11,
        Lz4CompressionLevel.Level12,
    ];

    private static readonly Lz4BlockSize[] AllBlockSizes =
    [
        Lz4BlockSize.Size64KiB,
        Lz4BlockSize.Size256KiB,
        Lz4BlockSize.Size1MiB,
        Lz4BlockSize.Size4MiB,
    ];

    [Fact]
    public void ConstructorsExposeDefaultsAndValidateArguments()
    {
        var defaultCodec = new Lz4CompressionCodec();
        defaultCodec.Compression.Should().Be(StreamCompression.Lz4);
        defaultCodec.Level.Should().Be(Lz4CompressionLevel.Fast);
        defaultCodec.BlockSize.Should().Be(Lz4BlockSize.Size64KiB);

        var sizedCodec = new Lz4CompressionCodec(Lz4BlockSize.Size1MiB);
        sizedCodec.Level.Should().Be(Lz4CompressionLevel.Fast);
        sizedCodec.BlockSize.Should().Be(Lz4BlockSize.Size1MiB);

        var hcCodec = new Lz4CompressionCodec(Lz4CompressionLevel.Level9, Lz4BlockSize.Size256KiB);
        hcCodec.Level.Should().Be(Lz4CompressionLevel.Level9);
        hcCodec.BlockSize.Should().Be(Lz4BlockSize.Size256KiB);

        foreach (var badLevel in new[]
                 {
                     -1,
                     1,
                     2,
                     13,
                     99,
                 })
        {
            FluentActions.Invoking(() => new Lz4CompressionCodec((Lz4CompressionLevel)badLevel))
                .Should()
                .Throw<ArgumentOutOfRangeException>();
        }

        foreach (var badSize in new[]
                 {
                     -1,
                     4,
                     99,
                 })
        {
            FluentActions.Invoking(() => new Lz4CompressionCodec((Lz4BlockSize)badSize))
                .Should()
                .Throw<ArgumentOutOfRangeException>();
        }
    }

    [Theory]
    [InlineData(Lz4BlockSize.Size64KiB, 0x40, 64 * 1024, 5)]
    [InlineData(Lz4BlockSize.Size256KiB, 0x50, 256 * 1024, 2)]
    [InlineData(Lz4BlockSize.Size1MiB, 0x60, 1024 * 1024, 1)]
    [InlineData(Lz4BlockSize.Size4MiB, 0x70, 4 * 1024 * 1024, 1)]
    public void BlockSizeControlsFrameDescriptorAndBlockCount(
        Lz4BlockSize blockSize,
        byte expectedBd,
        int expectedMaxBlockBytes,
        int expectedBlocks)
    {
        var payload = CreateStructuredPayload(300 * 1024);
        var defaultDecoder = new Lz4CompressionCodec();

        foreach (var level in new[]
                 {
                     Lz4CompressionLevel.Fast,
                     Lz4CompressionLevel.Level3,
                     Lz4CompressionLevel.Level10,
                 })
        {
            var codec = new Lz4CompressionCodec(level, blockSize);
            using var compressed = new PooledBufferWriter();
            codec.Compress(payload, compressed);

            var frame = compressed.WrittenSpan;
            frame[5].Should().Be(expectedBd);
            var stats = VerifyLz4FrameSpec(frame, payload);
            stats.BlockMaxSize.Should().Be(expectedMaxBlockBytes);
            stats.BlockCount.Should().Be(expectedBlocks);

            var restored = new byte[payload.Length];
            defaultDecoder.Decompress(compressed.WrittenMemory, restored).Should().Be(payload.Length);
            restored.Should().Equal(payload);
        }
    }

    [Fact]
    public void MultiBlockFourMiBPayloadRoundTripsInFastAndHcModes()
    {
        // Exceeds 4 MiB so multiple 4 MiB blocks are emitted and positions wrap the 64 KiB chain window many times.
        var payload = CreateStructuredPayload((4 * 1024 * 1024) + (128 * 1024));
        var decoder = new Lz4CompressionCodec();

        foreach (var level in new[]
                 {
                     Lz4CompressionLevel.Fast,
                     Lz4CompressionLevel.Level3,
                     Lz4CompressionLevel.Level10,
                 })
        {
            var codec = new Lz4CompressionCodec(level, Lz4BlockSize.Size4MiB);
            using var compressed = new PooledBufferWriter();
            codec.Compress(payload, compressed);

            var stats = VerifyLz4FrameSpec(compressed.WrittenSpan, payload);
            stats.BlockMaxSize.Should().Be(4 * 1024 * 1024);
            stats.BlockCount.Should().Be(2);

            var restored = new byte[payload.Length];
            decoder.Decompress(compressed.WrittenMemory, restored).Should().Be(payload.Length);
            restored.Should().Equal(payload);
        }
    }

    [Fact]
    public void AllLevelsAndBlockSizesRoundTripAndFollowBlockSpec()
    {
        var payload = CreateStructuredPayload(96 * 1024);
        var defaultDecoder = new Lz4CompressionCodec();

        foreach (var level in AllLevels)
        {
            foreach (var blockSize in AllBlockSizes)
            {
                var codec = new Lz4CompressionCodec(level, blockSize);
                using var compressed = new PooledBufferWriter();
                codec.Compress(payload, compressed);

                VerifyLz4FrameSpec(compressed.WrittenSpan, payload);
                var restored = new byte[payload.Length];
                defaultDecoder.Decompress(compressed.WrittenMemory, restored).Should().Be(payload.Length);
                restored.Should().Equal(payload);
            }
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(11)]
    [InlineData(12)]
    [InlineData(13)]
    [InlineData(14)]
    [InlineData(15)]
    [InlineData(16)]
    [InlineData(19)]
    [InlineData(64)]
    [InlineData(269)]
    [InlineData(270)]
    [InlineData(271)]
    [InlineData(4095)]
    [InlineData(4096)]
    [InlineData(4097)]
    [InlineData(65535)]
    [InlineData(65536)]
    [InlineData(65537)]
    [InlineData(131073)]
    public void HcLevelsHandleBoundaryLengthsAndPayloadShapes(int length)
    {
        var random = new Random(length + 41);
        var mixed = CreateMixedPayload(length, random);
        var incompressible = new byte[length];
        random.NextBytes(incompressible);
        var rle = Enumerable.Repeat((byte)0xA5, length).ToArray();
        var periodic = Enumerable.Range(0, length).Select(static i => (byte)(i % 7)).ToArray();

        foreach (var level in new[]
                 {
                     Lz4CompressionLevel.Level3,
                     Lz4CompressionLevel.Level6,
                     Lz4CompressionLevel.Level9,
                     Lz4CompressionLevel.Level10,
                     Lz4CompressionLevel.Level12,
                 })
        {
            var codec = new Lz4CompressionCodec(level, Lz4BlockSize.Size256KiB);
            foreach (var sample in new[]
                     {
                         mixed,
                         incompressible,
                         rle,
                         periodic,
                     })
            {
                using var compressed = new PooledBufferWriter();
                codec.Compress(sample, compressed);
                VerifyLz4FrameSpec(compressed.WrittenSpan, sample);
            }
        }
    }

    [Fact]
    public void HighCompressionLevelsBeatFastCompressionRatio()
    {
        var payload = CreateStructuredPayload(128 * 1024);

        var fastSize = CompressSize(
            new Lz4CompressionCodec(Lz4CompressionLevel.Fast, Lz4BlockSize.Size256KiB),
            payload);
        var level3Size = CompressSize(
            new Lz4CompressionCodec(Lz4CompressionLevel.Level3, Lz4BlockSize.Size256KiB),
            payload);
        var level9Size = CompressSize(
            new Lz4CompressionCodec(Lz4CompressionLevel.Level9, Lz4BlockSize.Size256KiB),
            payload);
        var level12Size = CompressSize(
            new Lz4CompressionCodec(Lz4CompressionLevel.Level12, Lz4BlockSize.Size256KiB),
            payload);

        level3Size.Should().BeLessThan(fastSize);
        level9Size.Should().BeLessThanOrEqualTo(level3Size);
        level12Size.Should().BeLessThanOrEqualTo(level9Size);
        level12Size.Should().BeLessThan(fastSize);
    }

    [Fact]
    public void LargerBlockSizeImprovesCompressionAcross64KiBBoundary()
    {
        // Two copies of a 50 KiB pseudo-random-but-identical block straddling the 64 KiB boundary.
        var chunk = new byte[50 * 1024];
        new Random(99).NextBytes(chunk);
        var payload = new byte[chunk.Length * 2];
        chunk.CopyTo(payload, 0);
        chunk.CopyTo(payload, chunk.Length);

        foreach (var level in new[]
                 {
                     Lz4CompressionLevel.Fast,
                     Lz4CompressionLevel.Level9,
                     Lz4CompressionLevel.Level12,
                 })
        {
            var size64KiB = CompressSize(new Lz4CompressionCodec(level, Lz4BlockSize.Size64KiB), payload);
            var size256KiB = CompressSize(new Lz4CompressionCodec(level, Lz4BlockSize.Size256KiB), payload);

            size256KiB.Should().BeLessThan(size64KiB);
        }
    }

    [Fact]
    public void WindowOffsetBoundary65535MatchesWhile65536DoesNot()
    {
        var token = Encoding.ASCII.GetBytes("UNIQUE-WINDOW-BOUNDARY-MATCH-PAYLOAD-0123456789!");
        var random = new Random(701);

        var at65535 = BuildSpacedRepeat(token, distance: 65535, random);
        var at65536 = BuildSpacedRepeat(token, distance: 65536, random);

        foreach (var level in new[]
                 {
                     Lz4CompressionLevel.Fast,
                     Lz4CompressionLevel.Level9,
                     Lz4CompressionLevel.Level12,
                 })
        {
            var codec = new Lz4CompressionCodec(level, Lz4BlockSize.Size256KiB);
            using var c1 = new PooledBufferWriter();
            codec.Compress(at65535, c1);
            VerifyLz4FrameSpec(c1.WrittenSpan, at65535);

            using var c2 = new PooledBufferWriter();
            codec.Compress(at65536, c2);
            VerifyLz4FrameSpec(c2.WrittenSpan, at65536);

            c1.WrittenCount.Should().BeLessThan(c2.WrittenCount);
        }
    }

    [Fact]
    public void OptimalParserHandlesWindowCutAndLiteralLengthThresholds()
    {
        // Dense overlapping matches that keep extending past OptimalWindow (4096 bytes),
        // interspersed with literal-length threshold crossings (14/15 and 269/270).
        var payload = BuildOptimalStressPayload();

        foreach (var level in new[]
                 {
                     Lz4CompressionLevel.Level10,
                     Lz4CompressionLevel.Level11,
                     Lz4CompressionLevel.Level12,
                 })
        {
            var codec = new Lz4CompressionCodec(level, Lz4BlockSize.Size256KiB);
            using var compressed = new PooledBufferWriter();
            codec.Compress(payload, compressed);

            VerifyLz4FrameSpec(compressed.WrittenSpan, payload);
            var restored = new byte[payload.Length];
            new Lz4CompressionCodec().Decompress(compressed.WrittenMemory, restored).Should().Be(payload.Length);
            restored.Should().Equal(payload);
        }
    }

    [Fact(Timeout = Limits.Test)]
    public Task SharedHcCodecInstancesAreThreadSafeAsync()
    {
        var lazyCodec = new Lz4CompressionCodec(Lz4CompressionLevel.Level9, Lz4BlockSize.Size256KiB);
        var optCodec = new Lz4CompressionCodec(Lz4CompressionLevel.Level12, Lz4BlockSize.Size256KiB);
        var decoder = new Lz4CompressionCodec();

        var tasks = Enumerable.Range(0, 16)
            .Select(i => Task.Run(() =>
            {
                var codec = (i & 1) == 0 ? lazyCodec : optCodec;
                var payload = CreateStructuredPayload(32 * 1024, seedOffset: i * 17);
                using var compressed = new PooledBufferWriter();
                codec.Compress(payload, compressed);

                var restored = new byte[payload.Length];
                decoder.Decompress(compressed.WrittenMemory, restored).Should().Be(payload.Length);
                restored.Should().Equal(payload);
            }))
            .ToArray();

        return Task.WhenAll(tasks);
    }

    [Theory(
        Timeout = Limits.Test,
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    [InlineData(Lz4CompressionLevel.Fast)]
    [InlineData(Lz4CompressionLevel.Level9)]
    [InlineData(Lz4CompressionLevel.Level12)]
    public void SteadyStateCompressAndDecompressDoNotAllocate(Lz4CompressionLevel level)
    {
        var codec = new Lz4CompressionCodec(level, Lz4BlockSize.Size256KiB);
        var payload = CreateStructuredPayload(16 * 1024);
        var restored = new byte[payload.Length];
        using var writer = new PooledBufferWriter(payload.Length + 64);

        var bytes = AllocationMeter.Measure(
            () =>
            {
                writer.Reset();
                codec.Compress(payload, writer);
                codec.Decompress(writer.WrittenMemory, restored);
            },
            warmup: 5,
            runs: 20);

        bytes.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CustomHcLz4CodecInteroperatesWithDefaultStreamConsumerAsync()
    {
        var broker = new TestBroker();
        await using var producerClient = broker.CreateClient(static options => options with
        {
            CompressionCodecs = [new Lz4CompressionCodec(Lz4CompressionLevel.Level9, Lz4BlockSize.Size256KiB)],
        });
        await using var consumerClient = broker.CreateClient();
        await using var producer = await producerClient.CreateProducerAsync(new StreamProducerOptions("events"));
        ReadOnlyMemory<byte>[] bodies =
        [
            CreateStructuredPayload(4096, seedOffset: 1),
            CreateStructuredPayload(4096, seedOffset: 2),
            CreateStructuredPayload(4096, seedOffset: 3),
        ];

        await producer.PublishCompressedBatchAsync(bodies, StreamCompression.Lz4);

        var received = broker.Received.Single();
        received.Compression.Should().Be((int)StreamCompression.Lz4);
        var publishBody = broker.Connections
            .SelectMany(static c => c.Get(StreamCommandKey.Publish))
            .Single()
            .Body;
        var batchEntry = publishBody[13..];
        var compressedPayload = batchEntry[11..];
        compressedPayload[5].Should().Be(0x50);

        var log = new List<byte[]>();
        await using var consumer = await consumerClient.ConsumeAsync(
            new StreamConsumerOptions("events")
            {
                Offset = StreamOffset.First,
            },
            (
                delivery,
                _) =>
            {
                log.Add(delivery.Body.ToArray());
                return ValueTask.CompletedTask;
            });

        var consumerConnection = broker.Connections
            .Single(static c => c.Get(StreamCommandKey.Subscribe).Length > 0);
        consumerConnection.Deliver(0, TestChunk.OfEntries(0, records: 3, batchEntry));

        await Eventually.TrueAsync(() => log.Count == 3, "all three HC-compressed messages are decompressed");
        for (var i = 0; i < bodies.Length; i++)
        {
            log[i].Should().Equal(bodies[i].ToArray());
        }
    }

    private static int CompressSize(
        Lz4CompressionCodec codec,
        byte[] payload)
    {
        using var writer = new PooledBufferWriter();
        codec.Compress(payload, writer);
        VerifyLz4FrameSpec(writer.WrittenSpan, payload);
        return writer.WrittenCount;
    }

    private static byte[] CreateStructuredPayload(
        int targetLength,
        int seedOffset = 0)
    {
        var sb = new StringBuilder(targetLength + 256);
        string[] services = ["orders", "payments", "inventory", "shipping", "notifications"];
        string[] levels = ["INFO", "WARN", "DEBUG"];
        var index = seedOffset;
        while (sb.Length < targetLength)
        {
            var current = index++;
            sb.Append(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"{{\"ts\":\"2026-12-29T12:{current % 60:D2}:{(current * 7) % 60:D2}Z\",\"svc\":\"{services[current % services.Length]}\",\"lvl\":\"{levels[current % levels.Length]}\",\"id\":\"evt-{current % 19:D4}-{(current * 13) % 97:D2}\",\"amt\":{(current * 37) % 10000},\"region\":\"eu-west-{(current % 3) + 1}\"}}\n"));
        }

        return Encoding.UTF8.GetBytes(sb.ToString())[..targetLength];
    }

    private static byte[] CreateMixedPayload(
        int length,
        Random random)
    {
        var data = new byte[length];
        for (var i = 0; i < length; i++)
        {
            data[i] = (i % 1024) < 512 ? (byte)(i % 13) : (byte)random.Next(256);
        }

        return data;
    }

    private static byte[] BuildSpacedRepeat(
        byte[] token,
        int distance,
        Random random)
    {
        // Leave 16 trailing bytes so the repeated token sits safely before MfLimit.
        var buffer = new byte[distance + token.Length + 16];
        random.NextBytes(buffer);
        token.CopyTo(buffer, 0);
        token.CopyTo(buffer, distance);
        return buffer;
    }

    private static byte[] BuildOptimalStressPayload()
    {
        var random = new Random(2026);
        using var ms = new MemoryStream();
        var dict = Encoding.ASCII.GetBytes(
            "alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-lambda-mu-nu-xi-omicron-pi-rho-sigma-tau-");
        ms.Write(dict);

        // Emit overlapping 5..12 byte slices of dict continuously for ~10 KiB to force OptimalWindow cut.
        for (var i = 0; i < 1400; i++)
        {
            var start = (i * 7) % (dict.Length - 12);
            var len = 5 + (i % 8);
            ms.Write(dict, start, len);
            if ((i % 40) == 0)
            {
                // Cross literal-length thresholds 15 and 270.
                var noise = new byte[(i % 80) == 0 ? 280 : 18];
                random.NextBytes(noise);
                ms.Write(noise);
            }
        }

        return ms.ToArray();
    }

    private static (int BlockMaxSize, int BlockCount) VerifyLz4FrameSpec(
        ReadOnlySpan<byte> frame,
        ReadOnlySpan<byte> expected)
    {
        BinaryPrimitives.ReadUInt32LittleEndian(frame).Should().Be(0x184D2204U);
        var flg = frame[4];
        var bd = frame[5];
        (flg & 0xC0).Should().Be(0x40);
        (flg & 0x20).Should().Be(0x20);
        (flg & 0x04).Should().Be(0x04);
        frame[6].Should().Be((byte)((XxHash32.HashToUInt32(frame.Slice(4, 2)) >> 8) & 0xFF));

        var blockMaxSize = ((bd >> 4) & 0x07) switch
        {
            4 => 64 * 1024,
            5 => 256 * 1024,
            6 => 1024 * 1024,
            7 => 4 * 1024 * 1024,
            _ => throw new InvalidDataException("Unexpected BD byte."),
        };

        var pos = 7;
        var blockCount = 0;
        var decoded = new byte[expected.Length];
        var outPos = 0;
        while (true)
        {
            var blockHeader = BinaryPrimitives.ReadUInt32LittleEndian(frame[pos..]);
            pos += sizeof(uint);
            if (blockHeader == 0)
            {
                break;
            }

            blockCount++;
            var uncompressed = (blockHeader & 0x80000000U) != 0;
            var blockSize = (int)(blockHeader & 0x7FFFFFFFU);
            blockSize.Should().BeLessThanOrEqualTo(blockMaxSize);
            var block = frame.Slice(pos, blockSize);
            pos += blockSize;
            if (uncompressed)
            {
                block.CopyTo(decoded.AsSpan(outPos));
                outPos += block.Length;
            }
            else
            {
                outPos += VerifyAndDecodeCompressedBlock(block, decoded.AsSpan(outPos), blockMaxSize);
            }
        }

        BinaryPrimitives.ReadUInt32LittleEndian(frame[pos..]).Should().Be(XxHash32.HashToUInt32(expected));
        (pos + sizeof(uint)).Should().Be(frame.Length);
        outPos.Should().Be(expected.Length);
        decoded.AsSpan().SequenceEqual(expected).Should().BeTrue();
        return (blockMaxSize, blockCount);
    }

    private static int VerifyAndDecodeCompressedBlock(
        ReadOnlySpan<byte> block,
        Span<byte> output,
        int blockMaxSize)
    {
        var inPos = 0;
        var outPos = 0;
        var lastMatchStart = -1;
        var lastMatchEnd = -1;
        var finalLiteralLength = -1;

        while (inPos < block.Length)
        {
            var token = block[inPos++];
            var litLen = ReadSpecLength(block, ref inPos, token >> 4);
            block.Slice(inPos, litLen).CopyTo(output[outPos..]);
            inPos += litLen;
            outPos += litLen;

            if (inPos == block.Length)
            {
                (token & 0x0F).Should().Be(0);
                finalLiteralLength = litLen;
                break;
            }

            var offset = BinaryPrimitives.ReadUInt16LittleEndian(block[inPos..]);
            inPos += sizeof(ushort);
            offset.Should().BePositive();
            ((int)offset).Should().BeLessThanOrEqualTo(outPos);

            var matchLen = ReadSpecLength(block, ref inPos, token & 0x0F) + 4;
            lastMatchStart = outPos;
            for (var i = 0; i < matchLen; i++)
            {
                output[outPos + i] = output[outPos - offset + i];
            }

            outPos += matchLen;
            lastMatchEnd = outPos;
            inPos.Should().BeLessThan(block.Length);
        }

        outPos.Should().BeLessThanOrEqualTo(blockMaxSize);
        block.Length.Should().BeLessThan(outPos);
        finalLiteralLength.Should().BeGreaterThanOrEqualTo(5);
        if (lastMatchStart >= 0)
        {
            lastMatchStart.Should().BeLessThanOrEqualTo(outPos - 12);
            lastMatchEnd.Should().BeLessThanOrEqualTo(outPos - 5);
        }

        return outPos;
    }

    private static int ReadSpecLength(
        ReadOnlySpan<byte> block,
        ref int pos,
        int initial)
    {
        var length = initial;
        if (initial < 15)
        {
            return length;
        }

        while (true)
        {
            var extra = block[pos++];
            length += extra;
            if (extra < 255)
            {
                return length;
            }
        }
    }
}
