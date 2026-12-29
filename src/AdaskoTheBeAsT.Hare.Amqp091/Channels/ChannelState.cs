namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>The life of a channel. It only moves forward.</summary>
internal enum ChannelState
{
    Open = 0,

    /// <summary>The client sent <c>channel.close</c>. Nothing else may be sent, and everything received is ignored.</summary>
    Closing = 1,

    Closed = 2,
}
