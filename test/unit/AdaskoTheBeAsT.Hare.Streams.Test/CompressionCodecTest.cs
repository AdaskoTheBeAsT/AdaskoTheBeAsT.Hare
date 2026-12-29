using System;
using System.IO;
using System.Linq;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test;

public sealed class CompressionCodecTest
{
    private static readonly byte[] Content = Encoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("message ", 500)));

    [Fact]
    public void GZip() => CheckRoundTrip(new GZipCompressionCodec(), StreamCompression.GZip);

#if NET11_0_OR_GREATER
    [Fact]
    public void Zstandard() => CheckRoundTrip(new ZstandardCompressionCodec(), StreamCompression.Zstandard);
#endif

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
