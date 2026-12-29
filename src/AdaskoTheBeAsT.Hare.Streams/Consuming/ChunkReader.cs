using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO.Hashing;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>
/// Reads the messages of one chunk after the other. A message is valid until the next call of <see cref="MoveNext"/>.
/// Every error in the data is a <see cref="HareProtocolException"/>.
/// </summary>
internal sealed class ChunkReader
{
    private const byte MagicAndVersion = 0x50;
    private const byte UserChunk = 0;
    private const byte TrackingSnapshotChunk = 2;
    private const byte BatchFlag = 0x80;
    private const int ReservedLength = 3;
    private const int BatchHeaderLength = sizeof(byte) + sizeof(ushort) + sizeof(uint) + sizeof(uint);

    private readonly CompressionCodecs _codecs;
    private readonly bool _verifiesChecksums;
    private readonly int _maxUncompressedSize;
    private ReadOnlyMemory<byte> _data;
    private int _position;
    private int _entriesLeft;
    private ReadOnlyMemory<byte> _batch;
    private int _batchPosition;
    private int _batchLeft;
    private byte[]? _uncompressed;
    private ulong _nextOffset;

    public ChunkReader(
        CompressionCodecs codecs,
        bool verifiesChecksums,
        int maxUncompressedSize)
    {
        _codecs = codecs;
        _verifiesChecksums = verifiesChecksums;
        _maxUncompressedSize = maxUncompressedSize;
    }

    public DateTimeOffset Timestamp { get; private set; }

    /// <summary>Gets the offset after the last message of the chunk.</summary>
    public ulong EndOffset { get; private set; }

    public ulong Offset { get; private set; }

    /// <summary>Gets the encoded AMQP message.</summary>
    public ReadOnlyMemory<byte> Message { get; private set; }

    public void Open(ReadOnlyMemory<byte> chunk)
    {
        var header = new StreamFrameReader(chunk.Span);
        if (header.ReadByte() != MagicAndVersion)
        {
            throw new HareProtocolException("The broker sent a chunk in an unknown format.");
        }

        var type = header.ReadByte();
        var entryCount = header.ReadUInt16();
        var recordCount = header.ReadUInt32();
        var timestamp = header.ReadInt64();
        header.ReadUInt64();
        _nextOffset = header.ReadUInt64();
        var checksum = header.ReadUInt32();
        var dataLength = header.ReadUInt32();
        header.ReadUInt32();
        var filterLength = header.ReadByte();
        header.Take(ReservedLength);
        if (type > TrackingSnapshotChunk
            || timestamp < 0
            || timestamp > DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()
            || _nextOffset >= ulong.MaxValue - recordCount)
        {
            throw new HareProtocolException("The broker sent a chunk with an invalid header.");
        }

        Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(timestamp);
        EndOffset = _nextOffset + recordCount;
        if (type != UserChunk)
        {
            // Only the broker itself has a use for the other types.
            _nextOffset = EndOffset;
            return;
        }

        _data = GetData(chunk[header.Position..], dataLength, filterLength);
        _entriesLeft = entryCount;
        if (_verifiesChecksums && Crc32.HashToUInt32(_data.Span) != checksum)
        {
            throw new HareProtocolException($"The checksum of the chunk at the offset {_nextOffset} is wrong.");
        }
    }

    /// <summary>Moves to the next message. Returns <see langword="false"/> after the last one.</summary>
    public bool MoveNext()
    {
        while (_batchLeft == 0)
        {
            CloseBatch();
            if (_entriesLeft == 0)
            {
                return EnsureComplete();
            }

            _entriesLeft--;
            if (_position < _data.Length
                && (_data.Span[_position] & BatchFlag) != 0)
            {
                OpenBatch();
            }
            else
            {
                SetMessage(TakeMessage(_data, ref _position));
                return true;
            }
        }

        _batchLeft--;
        SetMessage(TakeMessage(_batch, ref _batchPosition));
        if (_batchLeft == 0
            && _batchPosition != _batch.Length)
        {
            throw new HareProtocolException("A batch in a chunk is longer than its messages.");
        }

        return true;
    }

    /// <summary>Forgets the chunk and gives back the memory for uncompressed data.</summary>
    public void Close()
    {
        _data = default;
        _position = 0;
        _entriesLeft = 0;
        _batchLeft = 0;
        Message = default;
        CloseBatch();
    }

    /// <summary>
    /// The filter for whole chunks stands before the messages in a stream file. The broker does not send it today,
    /// although its size is in the header.
    /// </summary>
    private static ReadOnlyMemory<byte> GetData(
        ReadOnlyMemory<byte> rest,
        uint dataLength,
        byte filterLength)
    {
        if (rest.Length == dataLength)
        {
            return rest;
        }

        if (rest.Length != (long)dataLength + filterLength)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker sent a chunk with {rest.Length} instead of {dataLength} bytes of data."));
        }

        return rest[filterLength..];
    }

    private static ReadOnlyMemory<byte> TakeMessage(
        ReadOnlyMemory<byte> source,
        ref int position)
    {
        var rest = source[position..];
        if (rest.Length < sizeof(uint))
        {
            throw new HareProtocolException("A chunk ends in the middle of a message.");
        }

        var length = BinaryPrimitives.ReadUInt32BigEndian(rest.Span);
        if (length > (uint)(rest.Length - sizeof(uint)))
        {
            throw new HareProtocolException("A chunk ends in the middle of a message.");
        }

        var messageLength = (int)length;
        position += sizeof(uint) + messageLength;
        return rest.Slice(sizeof(uint), messageLength);
    }

    private void SetMessage(ReadOnlyMemory<byte> message)
    {
        if (_nextOffset == EndOffset)
        {
            throw new HareProtocolException("A chunk has more messages than its header says.");
        }

        Offset = _nextOffset++;
        Message = message;
    }

    private bool EnsureComplete() =>
        _nextOffset == EndOffset && _position == _data.Length
            ? false
            : throw new HareProtocolException("A chunk has fewer messages than its header says.");

    private void OpenBatch()
    {
        if (_data.Length - _position < BatchHeaderLength)
        {
            throw new HareProtocolException("A chunk ends in the middle of a batch.");
        }

        var header = _data.Span.Slice(_position, BatchHeaderLength);
        var compression = (StreamCompression)((header[0] >> 4) & 0x7);
        _batchLeft = BinaryPrimitives.ReadUInt16BigEndian(header[1..]);
        var uncompressedLength = BinaryPrimitives.ReadUInt32BigEndian(header[3..]);
        var length = BinaryPrimitives.ReadUInt32BigEndian(header[7..]);
        _position += BatchHeaderLength;
        if (length > (uint)(_data.Length - _position)
            || (compression == StreamCompression.None && length != uncompressedLength))
        {
            throw new HareProtocolException("A chunk has a batch with a wrong length.");
        }

        var content = _data.Slice(_position, (int)length);
        _position += (int)length;
        _batchPosition = 0;
        _batch = compression == StreamCompression.None
            ? content
            : Decompress(content, compression, uncompressedLength);
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "A codec of the application can throw anything for damaged data.")]
    private ReadOnlyMemory<byte> Decompress(
        ReadOnlyMemory<byte> content,
        StreamCompression compression,
        uint length)
    {
        if (length > (uint)_maxUncompressedSize)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"A compressed batch needs {length} bytes. The limit is {_maxUncompressedSize}."));
        }

        var codec = _codecs.Get(compression);
        _uncompressed = ArrayPool<byte>.Shared.Rent((int)length);
        var destination = _uncompressed.AsMemory(0, (int)length);
        int written;
        try
        {
            written = codec.Decompress(content, destination);
        }
        catch (Exception exception)
        {
            throw new HareProtocolException($"A batch with {compression} compression is damaged.", exception);
        }

        return written == length
            ? destination
            : throw new HareProtocolException("A compressed batch is shorter than its header says.");
    }

    private void CloseBatch()
    {
        _batch = default;
        if (_uncompressed is { } buffer)
        {
            _uncompressed = null;
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
