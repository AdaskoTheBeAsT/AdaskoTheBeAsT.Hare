using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Protocol;

public sealed class OneWayFrameTest
{
    [Fact]
    public void Credit() => Check(new CreditFrame(7, 10), "00000007 0009 0001 07 000a");

    [Fact]
    public void StoreOffset() =>
        Check(new StoreOffsetFrame("ref", "s", 5), "00000014 000a 0001 0003 726566 0001 73 0000000000000005");

    [Fact]
    public void Heartbeat() => Check(default(HeartbeatFrame), "00000004 0017 0001");

    [Fact]
    public void Tune() =>
        Check(new TuneFrame(new TuneSettings(1024 * 1024, 60)), "0000000c 8014 0001 00100000 0000003c");

    [Fact]
    public void CloseResponse() => Check(new CloseResponseFrame(9), "0000000a 8016 0001 00000009 0001");

    [Fact]
    public void ConsumerUpdateResponse()
    {
        Check(
            new ConsumerUpdateResponseFrame(9, StreamOffset.At(5)),
            "00000014 801a 0001 00000009 0001 0004 0000000000000005");
        Check(new ConsumerUpdateResponseFrame(9, StreamOffset.First), "0000000c 801a 0001 00000009 0001 0001");
        Check(new ConsumerUpdateResponseFrame(9, offset: null), "0000000c 801a 0001 00000009 0001 0000");
    }

    private static void Check<TFrame>(
        TFrame frame,
        string expected)
        where TFrame : struct, IOutboundFrame
    {
        using var writer = new PooledBufferWriter();
        writer.WriteByte(0xee);

        frame.Write(writer);

        Convert.ToHexString(writer.WrittenSpan[1..]).Should().Be(Convert.ToHexString(Hex.Parse(expected)));
    }
}
