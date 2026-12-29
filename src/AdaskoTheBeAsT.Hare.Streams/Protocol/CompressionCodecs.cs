using System;
using System.Collections.Generic;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>The built-in codecs together with those of the application.</summary>
internal sealed class CompressionCodecs
{
    private readonly Dictionary<StreamCompression, ICompressionCodec> _codecs = [];

    public CompressionCodecs(IEnumerable<ICompressionCodec> additional)
    {
        Add(new GZipCompressionCodec());
        Add(new SnappyCompressionCodec());
        Add(new Lz4CompressionCodec());
#if NET11_0_OR_GREATER
        Add(new ZstandardCompressionCodec());
#endif
        foreach (var codec in additional)
        {
            Add(codec);
        }
    }

    public ICompressionCodec Get(StreamCompression compression) =>
        _codecs.TryGetValue(compression, out var codec)
            ? codec
            : throw new NotSupportedException(
                $"There is no codec for {compression}. Add one to {nameof(StreamClientOptions)}.{nameof(StreamClientOptions.CompressionCodecs)}.");

    private void Add(ICompressionCodec codec) => _codecs[codec.Compression] = codec;
}
