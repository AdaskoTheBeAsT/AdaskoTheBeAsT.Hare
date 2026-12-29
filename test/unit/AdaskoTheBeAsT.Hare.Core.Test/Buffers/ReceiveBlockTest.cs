using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Buffers;

public sealed class ReceiveBlockTest
{
    [Fact]
    public void CountsReferences()
    {
        var block = ReceiveBlock.Rent(100);
        block.Capacity.Should().BeGreaterThanOrEqualTo(100);
        block.IsExclusive.Should().BeTrue();

        block.Retain();
        block.IsExclusive.Should().BeFalse();

        block.Release();
        block.IsExclusive.Should().BeTrue();
        block.Release();
        block.Capacity.Should().Be(0);
    }

    [Fact]
    public void KeepsDataUntilTheLastReleaseAndReportsMistakes()
    {
        var block = ReceiveBlock.Rent(100);
        block.GetSpan(0, 1)[0] = 42;
        block.Retain();
        block.Release();

        block.GetMemory(0, 1).Span[0].Should().Be(42);

        var frame = new ReceivedFrame(block, start: 0, length: 1);
        frame.Span.ToArray().Should().Equal(42);
        frame.Memory.Length.Should().Be(1);
    }
}
