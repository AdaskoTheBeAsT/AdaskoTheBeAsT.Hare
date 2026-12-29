namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>A consumer that the client has registered.</summary>
internal sealed record Subscription(
    BrokerConnection Connection,
    ushort Channel,
    string Queue,
    string Tag,
    bool NoAck)
{
    public void Deliver(
        ulong deliveryTag,
        string body = "",
        Amqp091Properties? properties = null) =>
        Connection.Send(Wire.Delivery(Channel, Tag, deliveryTag, System.Text.Encoding.UTF8.GetBytes(body), properties));
}
