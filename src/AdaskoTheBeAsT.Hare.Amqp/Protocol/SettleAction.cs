namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>What a consumer decides about a message.</summary>
internal enum SettleAction : byte
{
    Accept = 0,

    /// <summary>Dead-letters or drops the message.</summary>
    Discard,

    /// <summary>Gives the message back without counting a failure.</summary>
    Release,

    /// <summary>Gives the message back and counts a failed delivery.</summary>
    Fail,
}
