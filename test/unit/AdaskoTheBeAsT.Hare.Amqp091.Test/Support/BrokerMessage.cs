namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>A message that the client published.</summary>
/// <param name="Channel">The channel number.</param>
/// <param name="Sequence">The number of the message on its channel, starting at 1.</param>
/// <param name="Exchange">The exchange.</param>
/// <param name="RoutingKey">The routing key.</param>
/// <param name="Mandatory">The mandatory bit.</param>
/// <param name="Header">The properties as they were on the wire.</param>
/// <param name="Body">The body.</param>
internal sealed record BrokerMessage(
    ushort Channel,
    ulong Sequence,
    string Exchange,
    string RoutingKey,
    bool Mandatory,
    byte[] Header,
    byte[] Body);
