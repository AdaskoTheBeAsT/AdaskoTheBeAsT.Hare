using System;
using System.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Compresses and decompresses batches of messages. Calls can run at the same time.</summary>
public interface ICompressionCodec
{
    StreamCompression Compression { get; }

    void Compress(
        ReadOnlyMemory<byte> source,
        IBufferWriter<byte> destination);

    /// <summary>
    /// Fills <paramref name="destination"/>, which has the size that the sender declared. It throws
    /// <see cref="System.IO.InvalidDataException"/> when the data is damaged or needs more room.
    /// </summary>
    /// <returns>The number of bytes written.</returns>
    int Decompress(
        ReadOnlyMemory<byte> source,
        Memory<byte> destination);
}
