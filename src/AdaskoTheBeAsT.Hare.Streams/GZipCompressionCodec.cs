using System;
using System.Buffers;
using System.IO;
using System.IO.Compression;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>GZip, which every client library can read.</summary>
public sealed class GZipCompressionCodec : ICompressionCodec
{
    private readonly CompressionLevel _level;

    public GZipCompressionCodec(CompressionLevel level = CompressionLevel.Fastest)
    {
        _level = level;
    }

    public StreamCompression Compression => StreamCompression.GZip;

    public void Compress(
        ReadOnlyMemory<byte> source,
        IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        using var compressed = new MemoryStream();
        using (var gzip = new GZipStream(compressed, _level, leaveOpen: true))
        {
            gzip.Write(source.Span);
        }

        destination.Write(compressed.GetBuffer().AsSpan(0, (int)compressed.Length));
    }

    public int Decompress(
        ReadOnlyMemory<byte> source,
        Memory<byte> destination)
    {
        using var compressed = MemoryMarshal.TryGetArray(source, out var segment)
            ? new MemoryStream(segment.Array!, segment.Offset, segment.Count, writable: false)
            : new MemoryStream(source.ToArray(), writable: false);
        using var gzip = new GZipStream(compressed, CompressionMode.Decompress);
        var written = gzip.ReadAtLeast(destination.Span, destination.Length, throwOnEndOfStream: false);
        if (written == destination.Length
            && gzip.ReadByte() >= 0)
        {
            throw new InvalidDataException("The compressed data is longer than declared.");
        }

        return written;
    }
}
