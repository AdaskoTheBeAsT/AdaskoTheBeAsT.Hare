using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Threading;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Bytes that count how often somebody reads them.</summary>
internal sealed class CountingMemory(int length) : MemoryManager<byte>
{
    private readonly byte[] _data = new byte[length];
    private int _reads;

    public int Reads => Volatile.Read(ref _reads);

    /// <summary>Gets the bytes. In contrast to <see cref="MemoryManager{T}.Memory"/> this does not count as a read.</summary>
    public ReadOnlyMemory<byte> Content => CreateMemory(_data.Length);

    public override Span<byte> GetSpan()
    {
        Interlocked.Increment(ref _reads);
        return _data;
    }

    public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

    public override void Unpin() => throw new NotSupportedException();

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP010:Call base.Dispose(disposing)",
        Justification = "The base method is abstract.")]
    protected override void Dispose(bool disposing)
    {
        // The array needs no cleanup.
    }
}
