namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>What the client expects from the broker next.</summary>
internal enum HandshakeStage
{
    SaslHeader = 0,
    Mechanisms,
    Outcome,
    AmqpHeader,
    Open,
    Done,
}
