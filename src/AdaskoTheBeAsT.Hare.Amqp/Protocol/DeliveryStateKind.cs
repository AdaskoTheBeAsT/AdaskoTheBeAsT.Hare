namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The kind of an AMQP 1.0 delivery state.</summary>
internal enum DeliveryStateKind : byte
{
    None = 0,
    Received,
    Accepted,
    Rejected,
    Released,
    Modified,
    Declared,
    Transactional,
}
