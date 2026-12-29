using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>
/// The unread part of the received bytes, always contiguous. A partial frame is moved at most once, to where the
/// whole frame fits. Memory that a delivery still uses is never written again.
/// </summary>
internal sealed class ReceiveWindow : IDisposable
{
    private const int MinimumReadSize = 2048;

    private readonly int _blockSize;
    private readonly ReceiveBlockPool _pool;
    private ReceiveBlock _block;
    private int _start;
    private int _end;

    public ReceiveWindow(int blockSize)
    {
        _blockSize = blockSize;
        _pool = new ReceiveBlockPool(blockSize);
        _block = _pool.Rent(blockSize);
    }

    public int Length => _end - _start;

    public ReadOnlySpan<byte> Peek(int length) => _block.GetSpan(_start, length);

    /// <summary>Gets the first <paramref name="length"/> unread bytes as a frame.</summary>
    public ReceivedFrame GetFrame(int length) => new(_block, _start, length);

    public void Consume(int length) => _start += length;

    /// <summary>Gets memory to read into, placed so that <paramref name="needed"/> unread bytes fit in one piece.</summary>
    public Memory<byte> GetFreeMemory(int needed)
    {
        MakeRoom(needed);
        return _block.GetMemory(_end, _block.Capacity - _end);
    }

    public void Commit(int length) => _end += length;

    public void Dispose()
    {
        _block.Release();
        _pool.Dispose();
    }

    private void MakeRoom(int needed)
    {
        var unread = Length;
        var isShortOfRoom = _block.Capacity - _start < needed || _block.Capacity - _end < MinimumReadSize;
        if (_block.IsExclusive)
        {
            if (_start > 0
                && (unread == 0 || isShortOfRoom))
            {
                _block.GetSpan(_start, unread).CopyTo(_block.GetSpan(0, unread));
                _start = 0;
                _end = unread;
            }

            if (_block.Capacity >= needed)
            {
                return;
            }
        }
        else if (!isShortOfRoom)
        {
            return;
        }

        var next = _pool.Rent(Math.Max(needed, _blockSize));
        _block.GetSpan(_start, unread).CopyTo(next.GetSpan(0, unread));
        _block.Release();
        _block = next;
        _start = 0;
        _end = unread;
    }
}
