using System;
using System.Numerics;
using System.Threading;

namespace AdaskoTheBeAsT.Hare.Core.Buffers;

/// <summary>
/// A bounded per-connection cache of receive arrays. Closing the connection clears the cache so idle clients do not
/// leave buffers in <see cref="System.Buffers.ArrayPool{T}.Shared"/>.
/// </summary>
internal sealed class ReceiveBlockPool : IDisposable
{
    private const int MaxCachedArrays = 8;
    private const int MaxCachedArrayLength = 2 * 1024 * 1024;

    private readonly Lock _gate = new();
    private readonly int _blockSize;
    private readonly byte[]?[] _cache = new byte[MaxCachedArrays][];
    private int _count;
    private bool _disposed;

    public ReceiveBlockPool(int blockSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        _blockSize = blockSize;
    }

    public ReceiveBlock Rent(int minimumSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumSize);
        var targetSize = GetTargetSize(minimumSize);
        byte[]? array = null;
        lock (_gate)
        {
            if (!_disposed)
            {
                for (var i = _count - 1; i >= 0; i--)
                {
                    var candidate = _cache[i]!;
                    if (candidate.Length == targetSize)
                    {
                        _cache[i] = _cache[--_count];
                        _cache[_count] = null;
                        array = candidate;
                        break;
                    }
                }
            }
        }

        array ??= GC.AllocateUninitializedArray<byte>(targetSize);
        return ReceiveBlock.RentOwned(this, array);
    }

    public void Return(byte[] array)
    {
        if (array.Length > MaxCachedArrayLength)
        {
            return;
        }

        lock (_gate)
        {
            if (_disposed || _count >= _cache.Length)
            {
                return;
            }

            _cache[_count++] = array;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            Array.Clear(_cache, 0, _count);
            _count = 0;
        }
    }

    private int GetTargetSize(int minimumSize)
    {
        if (minimumSize <= _blockSize)
        {
            return _blockSize;
        }

        return minimumSize > (1 << 30)
            ? minimumSize
            : (int)BitOperations.RoundUpToPowerOf2((uint)minimumSize);
    }
}
