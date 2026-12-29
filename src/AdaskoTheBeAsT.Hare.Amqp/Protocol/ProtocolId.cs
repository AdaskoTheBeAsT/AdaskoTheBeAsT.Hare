namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The layer that a protocol header announces.</summary>
internal enum ProtocolId : byte
{
    Amqp = 0,
    Sasl = 3,
}
