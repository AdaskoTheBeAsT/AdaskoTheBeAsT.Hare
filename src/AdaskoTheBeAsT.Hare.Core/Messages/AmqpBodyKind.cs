namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>The form of an AMQP 1.0 message body.</summary>
public enum AmqpBodyKind : byte
{
    /// <summary>The message has no body.</summary>
    None = 0,

    /// <summary>Opaque bytes, the usual form.</summary>
    Data,

    /// <summary>One typed AMQP value.</summary>
    Value,

    /// <summary>One or more lists of typed AMQP values.</summary>
    Sequence,
}
