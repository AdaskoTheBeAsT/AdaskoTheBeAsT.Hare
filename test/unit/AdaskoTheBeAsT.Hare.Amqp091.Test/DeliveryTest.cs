using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test;

public sealed class DeliveryTest
{
    [Fact]
    public void CanBeCreatedToTestAHandler()
    {
        var acknowledger = new RecordingAcknowledger();
        var properties = new Amqp091Properties
        {
            MessageId = "m",
        };
        var delivery = Amqp091Delivery.Create(
            "e",
            "k",
            new byte[]
            {
                1,
            },
            properties,
            acknowledger,
            7,
            redelivered: true);

        (delivery.Exchange, delivery.RoutingKey, delivery.DeliveryTag, delivery.Redelivered)
            .Should()
            .Be(("e", "k", 7, true));
        delivery.Body.ToArray().Should().Equal(1);
        delivery.Properties.Should().BeSameAs(properties);
        delivery.IsSettled.Should().BeFalse();

        delivery.Ack();
        delivery.IsSettled.Should().BeTrue();
        delivery.Nack(requeue: false);
        delivery.Reject();
        delivery.Receipt.Ack();
        delivery.Receipt.Nack();
        delivery.Receipt.Reject(requeue: false);

        var expected = new[]
        {
            "ack 7 False",
            "nack 7 False False",
            "reject 7 True",
            "ack 7 False",
            "nack 7 False True",
            "reject 7 False",
        };
        acknowledger.Calls.Should().Equal(expected);
    }
}
