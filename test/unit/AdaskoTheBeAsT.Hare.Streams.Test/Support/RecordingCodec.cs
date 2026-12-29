using System;
using System.Buffers;
using System.Threading;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Counts its calls and does not change the data.</summary>
internal sealed class RecordingCodec : ICompressionCodec
{
    private int _compressed;

    public StreamCompression Compression => StreamCompression.Lz4;

    public int Compressed => Volatile.Read(ref _compressed);

    public void Compress(
        ReadOnlyMemory<byte> source,
        IBufferWriter<byte> destination)
    {
        destination.Write(source.Span);
        Interlocked.Increment(ref _compressed);
    }

    public int Decompress(
        ReadOnlyMemory<byte> source,
        Memory<byte> destination)
    {
        source.CopyTo(destination);
        return source.Length;
    }
}
