namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>Which method a message came with.</summary>
internal enum ContentKind
{
    None = 0,
    Delivery = 1,
    GetReply = 2,
    Return = 3,
}
