namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>The type of the content of an <see cref="AmqpValue"/>.</summary>
public enum AmqpValueKind : byte
{
    Null = 0,
    Boolean,
    UInt8,
    Int8,
    UInt16,
    Int16,
    UInt32,
    Int32,
    UInt64,
    Int64,
    Single,
    Double,
    Decimal,
    Char,
    Timestamp,
    Guid,
    Binary,
    String,
    Symbol,
    List,
    Array,
    Map,
    Described,
}
