using System.Text;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Protocol;

/// <summary>Published test vectors of the 32-bit variant. All clients must agree on the partition of a key.</summary>
public sealed class MurmurHash3Test
{
    [Theory]
    [InlineData("", 0, 0)]
    [InlineData("", 1, 0x514E28B7)]
    [InlineData("test", 0, 0xBA6BD213)]
    [InlineData("Hello, world!", 0x9747B28C, 0x24884CBA)]
    [InlineData("The quick brown fox jumps over the lazy dog", 0, 0x2E4FF723)]
    [InlineData("The quick brown fox jumps over the lazy dog", 0x9747B28C, 0x2FA826CD)]
    [InlineData("aaaa", 0x9747B28C, 0x5A97808A)]
    [InlineData("aaa", 0x9747B28C, 0x283E0130)]
    [InlineData("aa", 0x9747B28C, 0x5D211726)]
    [InlineData("a", 0x9747B28C, 0x7FA09EA6)]
    public void Compute(
        string text,
        uint seed,
        uint expected) =>
        MurmurHash3.Compute(Encoding.UTF8.GetBytes(text), seed).Should().Be(expected);
}
