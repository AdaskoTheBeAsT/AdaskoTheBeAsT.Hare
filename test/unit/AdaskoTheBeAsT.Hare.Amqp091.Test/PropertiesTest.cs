using System;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test;

public sealed class PropertiesTest
{
    [Fact]
    public void ConvertsTheDeliveryMode()
    {
        var properties = new Amqp091Properties();
        properties.Persistent.Should().BeFalse();

        properties.Persistent = true;
        properties.DeliveryMode.Should().Be(2);
        properties.Persistent = false;
        properties.DeliveryMode.Should().Be(1);
    }

    [Fact]
    public void ConvertsTheExpiration()
    {
        var properties = new Amqp091Properties
        {
            TimeToLive = TimeSpan.FromSeconds(1.5),
        };
        properties.Expiration.Should().Be("1500");
        properties.TimeToLive.Should().Be(TimeSpan.FromSeconds(1.5));

        properties.Expiration = "soon";
        properties.TimeToLive.Should().BeNull();
        properties.TimeToLive = null;
        properties.Expiration.Should().BeNull();
        properties.Invoking(p => p.TimeToLive = TimeSpan.FromDays(50)).Should().Throw<ArgumentOutOfRangeException>();
        properties.Invoking(p => p.TimeToLive = TimeSpan.FromSeconds(-1)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void ConvertsTheTimestamp()
    {
        var now = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var properties = new Amqp091Properties
        {
            Timestamp = now.AddMilliseconds(6),
        };
        properties.UnixTimestamp.Should().Be(now.ToUnixTimeSeconds());
        properties.Timestamp.Should().Be(now);

        properties.UnixTimestamp = long.MaxValue;
        properties.Timestamp.Should().BeNull();
        properties.UnixTimestamp = long.MinValue;
        properties.Timestamp.Should().BeNull();
        properties.Timestamp = null;
        properties.UnixTimestamp.Should().BeNull();
    }
}
