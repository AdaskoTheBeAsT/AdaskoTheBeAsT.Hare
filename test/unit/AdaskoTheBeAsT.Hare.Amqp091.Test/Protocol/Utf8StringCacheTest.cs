using System.Globalization;
using System.Text;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Protocol;

public sealed class Utf8StringCacheTest
{
    [Fact]
    public void ReturnsTheSameStringForTheSameBytes()
    {
        var cache = new Utf8StringCache();

        cache.Get("orders.żółw"u8).Should().Be("orders.żółw");
        cache.Get("orders.żółw"u8).Should().BeSameAs(cache.Get("orders.żółw"u8));
        cache.Get([]).Should().BeEmpty();
    }

    [Fact]
    public void ReturnsTheRightTextWhenKeysShareAPlace()
    {
        var cache = new Utf8StringCache();
        for (var i = 0; i < 5000; i++)
        {
            var text = (i % 1500).ToString(CultureInfo.InvariantCulture);
            cache.Get(Encoding.UTF8.GetBytes(text)).Should().Be(text);
        }
    }
}
