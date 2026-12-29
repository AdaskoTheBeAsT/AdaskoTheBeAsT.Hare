using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace AdaskoTheBeAsT.Hare.Core.Buffers;

/// <summary>
/// A growing output buffer on top of <see cref="ArrayPool{T}"/> with big-endian writes.
/// Bytes that were already written can be patched, and a failed frame can be cut off again.
/// </summary>
/// <remarks>Not thread safe. The owner serializes access.</remarks>
public sealed class PooledBufferWriter
    : IBufferWriter<byte>,
        IDisposable
{
    private const int MinimumCapacity = 256;

    private readonly int _initialCapacity;
    private readonly ArrayPool<byte>? _pool;
    private byte[] _buffer;
    private int _written;

    public PooledBufferWriter(int initialCapacity = 4096)
        : this(initialCapacity, ArrayPool<byte>.Shared)
    {
    }

    /// <summary>
    /// Creates a writer backed by <paramref name="pool"/>, or owned unpooled arrays when <paramref name="pool"/> is
    /// <see langword="null"/>.
    /// </summary>
    public PooledBufferWriter(
        int initialCapacity,
        ArrayPool<byte>? pool)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);
        _initialCapacity = Math.Max(initialCapacity, MinimumCapacity);
        _pool = pool;
        _buffer = RentBuffer(_initialCapacity);
    }

    public int WrittenCount => _written;

    public int Capacity => _buffer.Length;

    public ReadOnlySpan<byte> WrittenSpan => _buffer.AsSpan(0, _written);

    public ReadOnlyMemory<byte> WrittenMemory => _buffer.AsMemory(0, _written);

    public void Advance(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count > _buffer.Length - _written)
        {
            throw new InvalidOperationException("Cannot advance past the end of the buffer.");
        }

        _written += count;
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureCapacity(Math.Max(sizeHint, 1));
        return _buffer.AsMemory(_written);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureCapacity(Math.Max(sizeHint, 1));
        return _buffer.AsSpan(_written);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteByte(byte value)
    {
        EnsureCapacity(1);
        _buffer[_written++] = value;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteUInt16(ushort value)
    {
        EnsureCapacity(sizeof(ushort));
        BinaryPrimitives.WriteUInt16BigEndian(_buffer.AsSpan(_written), value);
        _written += sizeof(ushort);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteInt16(short value) => WriteUInt16(unchecked((ushort)value));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteUInt32(uint value)
    {
        EnsureCapacity(sizeof(uint));
        BinaryPrimitives.WriteUInt32BigEndian(_buffer.AsSpan(_written), value);
        _written += sizeof(uint);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteInt32(int value) => WriteUInt32(unchecked((uint)value));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteUInt64(ulong value)
    {
        EnsureCapacity(sizeof(ulong));
        BinaryPrimitives.WriteUInt64BigEndian(_buffer.AsSpan(_written), value);
        _written += sizeof(ulong);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteInt64(long value) => WriteUInt64(unchecked((ulong)value));

    public void WriteBytes(ReadOnlySpan<byte> value)
    {
        EnsureCapacity(value.Length);
        value.CopyTo(_buffer.AsSpan(_written));
        _written += value.Length;
    }

    /// <summary>Skips <paramref name="length"/> bytes that are patched later, and returns their position.</summary>
    public int Reserve(int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        EnsureCapacity(length);
        var position = _written;
        _buffer.AsSpan(position, length).Clear();
        _written += length;
        return position;
    }

    /// <summary>Gives write access to bytes that were already written.</summary>
    public Span<byte> GetWritten(
        int start,
        int length)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)start, (uint)_written, nameof(start));
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)length, (uint)(_written - start), nameof(length));
        return _buffer.AsSpan(start, length);
    }

    public void PatchByte(
        int position,
        byte value) =>
        GetWritten(position, 1)[0] = value;

    public void PatchUInt16(
        int position,
        ushort value) =>
        BinaryPrimitives.WriteUInt16BigEndian(GetWritten(position, sizeof(ushort)), value);

    public void PatchUInt32(
        int position,
        uint value) =>
        BinaryPrimitives.WriteUInt32BigEndian(GetWritten(position, sizeof(uint)), value);

    /// <summary>Drops everything after <paramref name="length"/>.</summary>
    public void Truncate(int length)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)length, (uint)_written, nameof(length));
        _written = length;
    }

    /// <summary>Empties the buffer. An array larger than <paramref name="retainLimit"/> goes back to the pool.</summary>
    public void Reset(int retainLimit = int.MaxValue)
    {
        _written = 0;
        if (_buffer.Length > retainLimit
            && _buffer.Length > _initialCapacity)
        {
            var oversized = _buffer;
            _buffer = RentBuffer(_initialCapacity);
            ReturnBuffer(oversized);
        }
    }

    public void Dispose()
    {
        var buffer = _buffer;
        if (buffer.Length == 0)
        {
            return;
        }

        _buffer = [];
        _written = 0;
        ReturnBuffer(buffer);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void EnsureCapacity(int additional)
    {
        if (additional > _buffer.Length - _written)
        {
            Grow(additional);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Grow(int additional)
    {
        ObjectDisposedException.ThrowIf(_buffer.Length == 0, this);
        var required = checked(_written + additional);
        var doubled = (int)Math.Min((uint)_buffer.Length * 2, (uint)Array.MaxLength);
        var larger = RentBuffer(Math.Max(required, doubled));
        Debug.Assert(larger.Length >= required, "The pool returned a short array.");
        _buffer.AsSpan(0, _written).CopyTo(larger);
        ReturnBuffer(_buffer);
        _buffer = larger;
    }

    private byte[] RentBuffer(int minimumLength)
    {
        if (_pool is not null)
        {
            return _pool.Rent(minimumLength);
        }

        var size = minimumLength > (1 << 30)
            ? minimumLength
            : (int)BitOperations.RoundUpToPowerOf2((uint)minimumLength);
        return GC.AllocateUninitializedArray<byte>(size);
    }

    private void ReturnBuffer(byte[] buffer) => _pool?.Return(buffer);
}
