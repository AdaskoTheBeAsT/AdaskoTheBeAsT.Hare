#if NET11_0_OR_GREATER
using System;
using System.Buffers;
using System.IO;
using System.IO.Compression;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Zstandard, which is faster and smaller than GZip. It needs .NET 11.</summary>
public sealed class ZstandardCompressionCodec : ICompressionCodec
{
    private readonly int _quality;

    public ZstandardCompressionCodec()
        : this(ZstandardCompressionOptions.DefaultQuality)
    {
    }

    public ZstandardCompressionCodec(int quality)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(quality, ZstandardCompressionOptions.MinQuality);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(quality, ZstandardCompressionOptions.MaxQuality);
        _quality = quality;
    }

    public StreamCompression Compression => StreamCompression.Zstandard;

    public void Compress(
        ReadOnlyMemory<byte> source,
        IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        var room = checked((int)ZstandardEncoder.GetMaxCompressedLength(source.Length));
        if (!ZstandardEncoder.TryCompress(
                source.Span,
                destination.GetSpan(room),
                out var written,
                _quality,
                ZstandardCompressionOptions.DefaultWindowLog2))
        {
            throw new InvalidOperationException("Zstandard compression failed.");
        }

        destination.Advance(written);
    }

    public int Decompress(
        ReadOnlyMemory<byte> source,
        Memory<byte> destination) =>
        ZstandardDecoder.TryDecompress(source.Span, destination.Span, out var written)
            ? written
            : throw new InvalidDataException("The compressed data is damaged or longer than declared.");
}
#endif
