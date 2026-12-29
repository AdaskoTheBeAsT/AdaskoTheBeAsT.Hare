using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Buffers;

public sealed class PooledBufferWriterTest
{
    [Fact]
    public void WritesBigEndianNumbers()
    {
        using var writer = new PooledBufferWriter();

        writer.WriteByte(0x01);
        writer.WriteUInt16(0x0203);
        writer.WriteUInt32(0x04050607);
        writer.WriteUInt64(0x08090a0b0c0d0e0f);
        writer.WriteInt16(-1);

        writer.WrittenSpan.ToArray()
            .Should()
            .Equal(
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
                9,
                10,
                11,
                12,
                13,
                14,
                15,
                0xff,
                0xff);
    }

    [Fact]
    public void KeepsContentWhileGrowing()
    {
        using var writer = new PooledBufferWriter(16);
        for (var i = 0; i < 10_000; i++)
        {
            writer.WriteInt32(i);
        }

        writer.WrittenCount.Should().Be(40_000);
        for (var i = 0; i < 10_000; i++)
        {
            System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(writer.WrittenSpan[(i * 4)..]).Should().Be(i);
        }
    }

    [Fact]
    public void PatchesReservedBytes()
    {
        using var writer = new PooledBufferWriter();
        var position = writer.Reserve(4);
        writer.WriteByte(9);

        writer.PatchUInt32(position, 0x01020304);

        writer.WrittenSpan.ToArray().Should().Equal(1, 2, 3, 4, 9);
    }

    [Fact]
    public void RejectsPatchOutsideWrittenBytes()
    {
        using var writer = new PooledBufferWriter();
        writer.WriteUInt16(1);

        var act = () => writer.PatchUInt32(0, 1);

        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void TruncateDropsTheEnd()
    {
        using var writer = new PooledBufferWriter();
        writer.WriteUInt32(1);
        writer.WriteUInt32(2);

        writer.Truncate(4);

        writer.WrittenCount.Should().Be(4);
    }

    [Fact]
    public void ResetReturnsOversizedArrays()
    {
        using var writer = new PooledBufferWriter(1024);
        writer.WriteBytes(new byte[100_000]);

        writer.Reset(retainLimit: 50_000);

        writer.WrittenCount.Should().Be(0);
        writer.Capacity.Should().BeLessThan(50_000);
    }

    [Fact]
    public void DisposedWriterRejectsWrites()
    {
        var writer = new PooledBufferWriter();
        writer.Dispose();
        writer.Dispose();

        var act = () => writer.WriteByte(1);

        act.Should().Throw<ObjectDisposedException>();
    }

    [Fact]
    public void UnpooledWriterGrowsAndResetsCleanly()
    {
        using var writer = new PooledBufferWriter(512, pool: null);
        writer.Capacity.Should().Be(512);
        writer.WriteBytes(new byte[20_000]);
        writer.WrittenCount.Should().Be(20_000);
        writer.Capacity.Should().BeGreaterThanOrEqualTo(20_000);

        writer.Reset(retainLimit: 4096);

        writer.WrittenCount.Should().Be(0);
        writer.Capacity.Should().Be(512);
    }
}
