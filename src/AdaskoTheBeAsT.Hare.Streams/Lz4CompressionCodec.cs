using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.IO.Hashing;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>LZ4 frame format compression, interoperable with RabbitMQ stream clients.</summary>
public sealed class Lz4CompressionCodec : ICompressionCodec
{
    private const uint FrameMagic = 0x184D2204U;
    private const uint SkippableMagicMask = 0xFFFFFFF0U;
    private const uint SkippableMagicPrefix = 0x184D2A50U;
    private const uint UncompressedBlockFlag = 0x80000000U;
    private const uint BlockSizeMask = 0x7FFFFFFFU;
    private const byte VersionMask = 0xC0;
    private const byte VersionOne = 0x40;
    private const byte BlockIndependenceBit = 0x20;
    private const byte BlockChecksumBit = 0x10;
    private const byte ContentSizeBit = 0x08;
    private const byte ContentChecksumBit = 0x04;
    private const byte ReservedFlgBit = 0x02;
    private const byte DictIdBit = 0x01;
    private const byte DefaultFlags = VersionOne | BlockIndependenceBit | ContentChecksumBit;
    private const byte BlockSize64KiBCode = 0x40;
    private const byte BlockSize256KiBCode = 0x50;
    private const byte BlockSize1MiBCode = 0x60;
    private const byte BlockSize4MiBCode = 0x70;
    private const byte ReservedBdMask = 0x8F;
    private const int BlockSize64KiBBytes = 64 * 1024;
    private const int BlockSize256KiBBytes = 256 * 1024;
    private const int BlockSize1MiBBytes = 1024 * 1024;
    private const int BlockSize4MiBBytes = 4 * 1024 * 1024;

    private readonly int _blockMaxSize;
    private readonly byte _blockDescriptor;

    public Lz4CompressionCodec()
        : this(Lz4CompressionLevel.Fast, Lz4BlockSize.Size64KiB)
    {
    }

    public Lz4CompressionCodec(Lz4BlockSize blockSize)
        : this(Lz4CompressionLevel.Fast, blockSize)
    {
    }

    public Lz4CompressionCodec(
        Lz4CompressionLevel level,
        Lz4BlockSize blockSize = Lz4BlockSize.Size64KiB)
    {
        ValidateLevel(level);
        ValidateBlockSize(blockSize);
        Level = level;
        BlockSize = blockSize;
        _blockMaxSize = GetBlockMaxSize(blockSize);
        _blockDescriptor = GetBlockDescriptor(blockSize);
    }

    public StreamCompression Compression => StreamCompression.Lz4;

    public Lz4CompressionLevel Level { get; }

    public Lz4BlockSize BlockSize { get; }

    public void Compress(
        ReadOnlyMemory<byte> source,
        IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        WriteFrameHeader(destination, _blockDescriptor);
        var input = source.Span;
        if (!input.IsEmpty)
        {
            if (input.Length < Lz4BlockCodec.MfLimit + 1)
            {
                WriteUncompressedBlock(input, destination);
            }
            else if (Level == Lz4CompressionLevel.Fast)
            {
                CompressFastBlocks(input, destination);
            }
            else
            {
                CompressHcBlocks(input, destination);
            }
        }

        WriteFrameFooter(input, destination);
    }

    public int Decompress(
        ReadOnlyMemory<byte> source,
        Memory<byte> destination)
    {
        var input = source.Span;
        if (input.IsEmpty)
        {
            throw new InvalidDataException("The LZ4 frame is empty.");
        }

        var output = destination.Span;
        var inPos = 0;
        var outPos = 0;
        while (inPos < input.Length)
        {
            if (input.Length - inPos < sizeof(uint))
            {
                throw new InvalidDataException("The LZ4 stream ended in the middle of a frame magic number.");
            }

            var magic = BinaryPrimitives.ReadUInt32LittleEndian(input[inPos..]);
            inPos += sizeof(uint);
            if ((magic & SkippableMagicMask) == SkippableMagicPrefix)
            {
                SkipFrame(input, ref inPos);
                continue;
            }

            if (magic != FrameMagic)
            {
                throw new InvalidDataException("The LZ4 frame magic number is invalid.");
            }

            outPos += DecodeFrame(input, ref inPos, output[outPos..]);
        }

        return outPos;
    }

    private static void ValidateLevel(Lz4CompressionLevel level)
    {
        switch (level)
        {
            case Lz4CompressionLevel.Fast:
            case Lz4CompressionLevel.Level3:
            case Lz4CompressionLevel.Level4:
            case Lz4CompressionLevel.Level5:
            case Lz4CompressionLevel.Level6:
            case Lz4CompressionLevel.Level7:
            case Lz4CompressionLevel.Level8:
            case Lz4CompressionLevel.Level9:
            case Lz4CompressionLevel.Level10:
            case Lz4CompressionLevel.Level11:
            case Lz4CompressionLevel.Level12:
                return;
            default:
                throw new ArgumentOutOfRangeException(
                    nameof(level),
                    level,
                    "The LZ4 compression level is not supported.");
        }
    }

    private static void ValidateBlockSize(Lz4BlockSize blockSize)
    {
        switch (blockSize)
        {
            case Lz4BlockSize.Size64KiB:
            case Lz4BlockSize.Size256KiB:
            case Lz4BlockSize.Size1MiB:
            case Lz4BlockSize.Size4MiB:
                return;
            default:
                throw new ArgumentOutOfRangeException(
                    nameof(blockSize),
                    blockSize,
                    "The LZ4 block size is not supported.");
        }
    }

    private static int GetBlockMaxSize(Lz4BlockSize blockSize) =>
        blockSize switch
        {
            Lz4BlockSize.Size64KiB => BlockSize64KiBBytes,
            Lz4BlockSize.Size256KiB => BlockSize256KiBBytes,
            Lz4BlockSize.Size1MiB => BlockSize1MiBBytes,
            Lz4BlockSize.Size4MiB => BlockSize4MiBBytes,
            _ => throw new ArgumentOutOfRangeException(
                nameof(blockSize),
                blockSize,
                "The LZ4 block size is not supported."),
        };

    private static byte GetBlockDescriptor(Lz4BlockSize blockSize) =>
        blockSize switch
        {
            Lz4BlockSize.Size64KiB => BlockSize64KiBCode,
            Lz4BlockSize.Size256KiB => BlockSize256KiBCode,
            Lz4BlockSize.Size1MiB => BlockSize1MiBCode,
            Lz4BlockSize.Size4MiB => BlockSize4MiBCode,
            _ => throw new ArgumentOutOfRangeException(
                nameof(blockSize),
                blockSize,
                "The LZ4 block size is not supported."),
        };

    private static void WriteFrameHeader(
        IBufferWriter<byte> destination,
        byte blockDescriptor)
    {
        var header = destination.GetSpan(7);
        BinaryPrimitives.WriteUInt32LittleEndian(header, FrameMagic);
        header[4] = DefaultFlags;
        header[5] = blockDescriptor;
        header[6] = ComputeHeaderChecksum(header.Slice(4, 2));
        destination.Advance(7);
    }

    private static void WriteBlockPayload(
        ReadOnlySpan<byte> payload,
        uint header,
        IBufferWriter<byte> destination)
    {
        var target = destination.GetSpan(sizeof(uint) + payload.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(target, header);
        payload.CopyTo(target[sizeof(uint)..]);
        destination.Advance(sizeof(uint) + payload.Length);
    }

    private static void WriteUncompressedBlock(
        ReadOnlySpan<byte> block,
        IBufferWriter<byte> destination) =>
        WriteBlockPayload(block, UncompressedBlockFlag | (uint)block.Length, destination);

    private static void WriteFrameFooter(
        ReadOnlySpan<byte> original,
        IBufferWriter<byte> destination)
    {
        var footer = destination.GetSpan(sizeof(uint) * 2);
        BinaryPrimitives.WriteUInt32LittleEndian(footer, 0);
        BinaryPrimitives.WriteUInt32LittleEndian(footer[sizeof(uint)..], XxHash32.HashToUInt32(original));
        destination.Advance(sizeof(uint) * 2);
    }

    private static void SkipFrame(
        ReadOnlySpan<byte> input,
        ref int inPos)
    {
        if (input.Length - inPos < sizeof(uint))
        {
            throw new InvalidDataException("The LZ4 skippable frame is missing its length.");
        }

        var skipLength = BinaryPrimitives.ReadUInt32LittleEndian(input[inPos..]);
        inPos += sizeof(uint);
        if (skipLength > (uint)(input.Length - inPos))
        {
            throw new InvalidDataException("The LZ4 skippable frame extends past the end of the input.");
        }

        inPos += (int)skipLength;
    }

    private static int DecodeFrame(
        ReadOnlySpan<byte> input,
        ref int inPos,
        Span<byte> output)
    {
        var descriptor = ReadFrameDescriptor(input, ref inPos, output.Length);
        var frameWritten = DecodeBlocks(input, ref inPos, output, descriptor);
        if (descriptor.HasContentSize
            && (ulong)frameWritten != descriptor.ContentSize)
        {
            throw new InvalidDataException("The LZ4 frame decoded length does not match its content size.");
        }

        if (descriptor.HasContentChecksum)
        {
            VerifyChecksum(input, ref inPos, output[..frameWritten], "content");
        }

        return frameWritten;
    }

    private static Lz4FrameDescriptor ReadFrameDescriptor(
        ReadOnlySpan<byte> input,
        ref int inPos,
        int maxOutputLength)
    {
        var descriptorStart = inPos;
        if (input.Length - inPos < 3)
        {
            throw new InvalidDataException("The LZ4 frame descriptor is truncated.");
        }

        var flg = input[inPos++];
        var bd = input[inPos++];
        ValidateFlags(flg, bd, out var blockMaxSize);
        var hasContentSize = (flg & ContentSizeBit) != 0;
        ulong contentSize = 0;
        if (hasContentSize)
        {
            if (input.Length - inPos < sizeof(ulong))
            {
                throw new InvalidDataException("The LZ4 frame content size is truncated.");
            }

            contentSize = BinaryPrimitives.ReadUInt64LittleEndian(input[inPos..]);
            inPos += sizeof(ulong);
            if (contentSize > (ulong)maxOutputLength)
            {
                throw new InvalidDataException("The LZ4 frame content size exceeds the declared size.");
            }
        }

        if (inPos >= input.Length)
        {
            throw new InvalidDataException("The LZ4 frame header checksum is missing.");
        }

        var expectedHc = ComputeHeaderChecksum(input[descriptorStart..inPos]);
        var actualHc = input[inPos++];
        if (actualHc != expectedHc)
        {
            throw new InvalidDataException("The LZ4 frame header checksum does not match.");
        }

        return new Lz4FrameDescriptor(
            IndependentBlocks: (flg & BlockIndependenceBit) != 0,
            HasBlockChecksum: (flg & BlockChecksumBit) != 0,
            HasContentSize: hasContentSize,
            HasContentChecksum: (flg & ContentChecksumBit) != 0,
            BlockMaxSize: blockMaxSize,
            ContentSize: contentSize);
    }

    private static void ValidateFlags(
        byte flg,
        byte bd,
        out int blockMaxSize)
    {
        if ((flg & VersionMask) != VersionOne
            || (flg & ReservedFlgBit) != 0)
        {
            throw new InvalidDataException("The LZ4 frame flags are unsupported or invalid.");
        }

        if ((flg & DictIdBit) != 0)
        {
            throw new InvalidDataException("LZ4 preset dictionaries are not supported.");
        }

        if ((bd & ReservedBdMask) != 0)
        {
            throw new InvalidDataException("The LZ4 frame block descriptor is invalid.");
        }

        blockMaxSize = ((bd >> 4) & 0x07) switch
        {
            4 => BlockSize64KiBBytes,
            5 => BlockSize256KiBBytes,
            6 => BlockSize1MiBBytes,
            7 => BlockSize4MiBBytes,
            _ => throw new InvalidDataException("The LZ4 frame block maximum size is invalid."),
        };
    }

    private static int DecodeBlocks(
        ReadOnlySpan<byte> input,
        ref int inPos,
        Span<byte> output,
        Lz4FrameDescriptor descriptor)
    {
        var outPos = 0;
        while (true)
        {
            if (input.Length - inPos < sizeof(uint))
            {
                throw new InvalidDataException("The LZ4 frame ended before the end mark.");
            }

            var blockHeader = BinaryPrimitives.ReadUInt32LittleEndian(input[inPos..]);
            inPos += sizeof(uint);
            if (blockHeader == 0)
            {
                return outPos;
            }

            var isUncompressed = (blockHeader & UncompressedBlockFlag) != 0;
            var blockSize = blockHeader & BlockSizeMask;
            if (blockSize > (uint)descriptor.BlockMaxSize
                || blockSize > (uint)(input.Length - inPos))
            {
                throw new InvalidDataException("The LZ4 block length is invalid or truncated.");
            }

            var blockData = input.Slice(inPos, (int)blockSize);
            inPos += (int)blockSize;
            if (descriptor.HasBlockChecksum)
            {
                VerifyChecksum(input, ref inPos, blockData, "block");
            }

            DecodeBlock(blockData, isUncompressed, output, ref outPos, descriptor);
        }
    }

    private static void DecodeBlock(
        ReadOnlySpan<byte> blockData,
        bool isUncompressed,
        Span<byte> output,
        ref int outPos,
        Lz4FrameDescriptor descriptor)
    {
        if (isUncompressed)
        {
            if (blockData.Length > output.Length - outPos)
            {
                throw new InvalidDataException("The LZ4 uncompressed block exceeds the declared size.");
            }

            blockData.CopyTo(output[outPos..]);
            outPos += blockData.Length;
            return;
        }

        var windowStart = descriptor.IndependentBlocks ? outPos : 0;
        outPos += Lz4BlockCodec.Decompress(blockData, output, outPos, windowStart, descriptor.BlockMaxSize);
    }

    private static void VerifyChecksum(
        ReadOnlySpan<byte> input,
        ref int inPos,
        ReadOnlySpan<byte> data,
        string kind)
    {
        if (input.Length - inPos < sizeof(uint))
        {
            throw new InvalidDataException($"The LZ4 {kind} checksum is truncated.");
        }

        var expected = BinaryPrimitives.ReadUInt32LittleEndian(input[inPos..]);
        inPos += sizeof(uint);
        if (XxHash32.HashToUInt32(data) != expected)
        {
            throw new InvalidDataException($"The LZ4 {kind} checksum does not match.");
        }
    }

    private static byte ComputeHeaderChecksum(ReadOnlySpan<byte> descriptor) =>
        (byte)((XxHash32.HashToUInt32(descriptor) >> 8) & 0xFF);

    private void CompressFastBlocks(
        ReadOnlySpan<byte> input,
        IBufferWriter<byte> destination)
    {
        var maxBlock = Math.Min(input.Length, _blockMaxSize);
        var tempBuffer = ArrayPool<byte>.Shared.Rent(maxBlock);
        var hashTable = ArrayPool<int>.Shared.Rent(Lz4BlockCodec.HashTableSize);
        try
        {
            var tableSpan = hashTable.AsSpan(0, Lz4BlockCodec.HashTableSize);
            var offset = 0;
            while (offset < input.Length)
            {
                var blockLength = Math.Min(_blockMaxSize, input.Length - offset);
                var block = input.Slice(offset, blockLength);
                if (Lz4BlockCodec.TryCompress(
                        block,
                        tempBuffer.AsSpan(0, blockLength),
                        tableSpan,
                        out var compressedLength))
                {
                    WriteBlockPayload(tempBuffer.AsSpan(0, compressedLength), (uint)compressedLength, destination);
                }
                else
                {
                    WriteUncompressedBlock(block, destination);
                }

                offset += blockLength;
            }
        }
        finally
        {
            ArrayPool<int>.Shared.Return(hashTable);
            ArrayPool<byte>.Shared.Return(tempBuffer);
        }
    }

    private void CompressHcBlocks(
        ReadOnlySpan<byte> input,
        IBufferWriter<byte> destination)
    {
        var maxBlock = Math.Min(input.Length, _blockMaxSize);
        var tempBuffer = ArrayPool<byte>.Shared.Rent(maxBlock);
        var hashTable = ArrayPool<int>.Shared.Rent(Lz4HcBlockCodec.HashTableSize);
        var chainTable = ArrayPool<ushort>.Shared.Rent(Lz4HcBlockCodec.WindowSize);
        var optimalNodes = Level >= Lz4CompressionLevel.Level10
            ? ArrayPool<Lz4OptimalNode>.Shared.Rent(Lz4HcBlockCodec.OptimalBufferSize)
            : null;
        try
        {
            var tableSpan = hashTable.AsSpan(0, Lz4HcBlockCodec.HashTableSize);
            var chainSpan = chainTable.AsSpan(0, Lz4HcBlockCodec.WindowSize);
            var optimalSpan = optimalNodes is null
                ? Span<Lz4OptimalNode>.Empty
                : optimalNodes.AsSpan(0, Lz4HcBlockCodec.OptimalBufferSize);
            var offset = 0;
            while (offset < input.Length)
            {
                var blockLength = Math.Min(_blockMaxSize, input.Length - offset);
                var block = input.Slice(offset, blockLength);
                if (Lz4HcBlockCodec.TryCompress(
                        block,
                        tempBuffer.AsSpan(0, blockLength),
                        tableSpan,
                        chainSpan,
                        optimalSpan,
                        Level,
                        out var compressedLength))
                {
                    WriteBlockPayload(tempBuffer.AsSpan(0, compressedLength), (uint)compressedLength, destination);
                }
                else
                {
                    WriteUncompressedBlock(block, destination);
                }

                offset += blockLength;
            }
        }
        finally
        {
            if (optimalNodes is not null)
            {
                ArrayPool<Lz4OptimalNode>.Shared.Return(optimalNodes);
            }

            ArrayPool<ushort>.Shared.Return(chainTable);
            ArrayPool<int>.Shared.Return(hashTable);
            ArrayPool<byte>.Shared.Return(tempBuffer);
        }
    }
}
